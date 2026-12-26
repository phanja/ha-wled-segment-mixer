"""Persistent config, deduplication, Look Library, and per-segment WLED scheduler."""

from __future__ import annotations

import asyncio
import json
import os
import random
import re
import time
from pathlib import Path
from typing import Any

from app.wled import (
    build_segment_patch,
    classify_color_family,
    effect_signature,
    fetch_device_snapshot,
    post_power,
    post_segment_patch,
    post_segment_reverse,
    resolve_swatch_colors,
)

DEFAULT_DEVICES: list[dict[str, Any]] = []

DATA_DIR = Path(os.environ.get("WLED_MIXER_DATA_DIR", "/data" if Path("/data").is_dir() else "./data"))
CONFIG_PATH = DATA_DIR / "mixer_config.json"
OPTIONS_PATH = Path("/data/options.json")


def _slugify(text: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "_", text.lower()).strip("_")
    return slug or f"wled_{int(time.time())}"


def _default_config() -> dict[str, Any]:
    devices = list(DEFAULT_DEVICES)
    default_season = "All"
    if OPTIONS_PATH.is_file():
        try:
            opts = json.loads(OPTIONS_PATH.read_text(encoding="utf-8"))
            if isinstance(opts.get("devices"), list) and opts["devices"]:
                devices = [
                    {
                        "id": str(d.get("id") or _slugify(str(d.get("name") or d.get("ip")))),
                        "name": str(d.get("name") or d.get("ip")),
                        "ip": str(d["ip"]).strip(),
                        "enabled": bool(d.get("enabled", True)),
                    }
                    for d in opts["devices"]
                    if isinstance(d, dict) and d.get("ip")
                ]
            if opts.get("default_season"):
                default_season = str(opts["default_season"])
        except Exception as exc:
            print(f"[config] Failed to read {OPTIONS_PATH}: {exc}", flush=True)

    return {
        "active_season": default_season,
        "running": False,
        "devices": devices,
        # keyed by f"{device_id}:{seg_id}"
        "segments": {},
        # persistent Look Library keyed by f"{device_id}:{seg_id}"
        "looks": {},
    }


def _default_segment_cfg(enabled: bool = False) -> dict[str, Any]:
    return {
        "enabled": bool(enabled),
        "locked": False,
        "mode": "shuffle",
        "min_seconds": 15,
        "max_seconds": 45,
        "transition_ds": 7,
        "keep_brightness": True,
        "keep_reverse": False,
        "dedupe": True,
        "use_saved_looks": False,
        "avoid_neighbor_colors": True,
        # Optional list of neighbor keys ("device_id:seg_id"); empty = auto by physical LED order
        "neighbors": [],
        # Optional per-effect rules for live presets, keyed by effect signature:
        # { "<sig>": {"color_pool": [{"id", "type", "name", "pal", "col"}, ...]} }
        "preset_color_rules": {},
        # Empty list means "auto: all presets in active season where segment is on"
        "presets": [],
        "source_segment_id": None,
    }


def _sig_for_pseg(pseg: dict[str, Any]) -> str:
    return str(pseg.get("sig") or effect_signature(pseg.get("raw", {})))


def _auto_look_name(pseg: dict[str, Any]) -> str:
    fx = str(pseg.get("fx_name") or f"FX {pseg.get('fx', 0)}")
    pal = str(pseg.get("pal_name") or "").strip()
    sx = int(pseg.get("sx", 128))
    if pal and pal.lower() != "default":
        return f"{fx} · {pal} (s{sx})"
    return f"{fx} (s{sx})"


class MixerEngine:
    """Manages WLED snapshots, Look Library, config persistence, and per-segment timers."""

    def __init__(self) -> None:
        self.config: dict[str, Any] = self._load_config()
        self.snapshots: dict[str, dict[str, Any]] = {}
        self.errors: dict[str, str] = {}
        self.last_sync: dict[str, float] = {}
        self.device_locks: dict[str, asyncio.Lock] = {}
        self.runtime: dict[str, dict[str, Any]] = {}
        self._loop_task: asyncio.Task[None] | None = None
        self._wake_event = asyncio.Event()
        self._needs_resync: set[str] = set()
        self._resync_attempted_at: dict[str, float] = {}
        self.activity_log: list[dict[str, Any]] = []

    def _load_config(self) -> dict[str, Any]:
        if CONFIG_PATH.is_file():
            try:
                cfg = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
                if isinstance(cfg, dict) and "devices" in cfg:
                    cfg.setdefault("active_season", "All")
                    cfg.setdefault("running", False)
                    cfg.setdefault("segments", {})
                    cfg.setdefault("looks", {})
                    return cfg
            except Exception as exc:
                print(f"[config] Failed to read {CONFIG_PATH}: {exc}", flush=True)
        return _default_config()

    def save_config(self) -> None:
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        tmp = CONFIG_PATH.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.config, indent=2), encoding="utf-8")
        tmp.replace(CONFIG_PATH)

    def _seg_key(self, device_id: str, seg_id: int) -> str:
        return f"{device_id}:{seg_id}"

    def _get_lock(self, device_id: str) -> asyncio.Lock:
        if device_id not in self.device_locks:
            self.device_locks[device_id] = asyncio.Lock()
        return self.device_locks[device_id]

    def _get_device(self, device_id: str) -> dict[str, Any] | None:
        for d in self.config["devices"]:
            if d["id"] == device_id:
                return d
        return None

    def _log(self, message: str, level: str = "info") -> None:
        entry = {"ts": time.time(), "level": level, "message": message}
        self.activity_log.insert(0, entry)
        del self.activity_log[40:]
        print(f"[mixer:{level}] {message}", flush=True)

    def _ensure_segment_config(self, device_id: str, seg: dict[str, Any]) -> dict[str, Any]:
        key = self._seg_key(device_id, seg["id"])
        cfg = self.config["segments"].get(key)
        if cfg is None:
            cfg = _default_segment_cfg(enabled=bool(seg.get("on", False)))
            self.config["segments"][key] = cfg
        else:
            cfg.setdefault("dedupe", True)
            cfg.setdefault("use_saved_looks", False)
            cfg.setdefault("keep_brightness", True)
            cfg.setdefault("keep_reverse", False)
            cfg.setdefault("avoid_neighbor_colors", True)
            cfg.setdefault("neighbors", [])
            cfg.setdefault("preset_color_rules", {})
            cfg.setdefault("presets", [])
            cfg.setdefault("source_segment_id", None)
        return cfg

    def _get_rt(self, key: str) -> dict[str, Any]:
        return self.runtime.setdefault(
            key,
            {
                "last_id": None,
                "last_sig": None,
                "last_label": None,
                "last_preset_id": None,
                "last_preset_name": None,
                "next_change_at": None,
                "seq_index": 0,
            },
        )

    def _build_grouped_preset_looks(
        self, device_id: str, seg_id: int, season: str | None = None, include_all_seasons: bool = False
    ) -> list[dict[str, Any]]:
        """Build preset look entries for a segment, optionally deduplicated by effect signature."""
        snap = self.snapshots.get(device_id)
        if not snap:
            return []
        key = self._seg_key(device_id, seg_id)
        seg_cfg = self.config["segments"].get(key, {})
        active_season = season or self.config.get("active_season", "All")
        dedupe = bool(seg_cfg.get("dedupe", True))
        selected_ids = {str(x) for x in seg_cfg.get("presets", [])}
        src_sid = str(
            seg_cfg["source_segment_id"]
            if seg_cfg.get("source_segment_id") is not None
            else seg_id
        )
        rt = self.runtime.get(key, {})

        # Collect raw entries matching season (or all seasons for UI display)
        raw_entries: list[dict[str, Any]] = []
        for pid, preset in snap["presets"].items():
            if preset["season"] == "System":
                continue
            pseg = preset["segments"].get(src_sid)
            if not pseg:
                continue
            if not include_all_seasons and active_season != "All" and preset["season"] != active_season:
                continue
            is_pinned = pid in selected_ids or preset["name"] in selected_ids
            raw_entries.append(
                {
                    "pid": pid,
                    "name": preset["name"],
                    "season": preset["season"],
                    "pseg": pseg,
                    "sig": _sig_for_pseg(pseg),
                    "pinned": is_pinned,
                }
            )

        # Add per-item color rule metadata to grouped live preset looks
        preset_rules = seg_cfg.get("preset_color_rules") or {}
        if not dedupe:
            out: list[dict[str, Any]] = []
            for e in raw_entries:
                pseg = e["pseg"]
                in_pool = e["pinned"] if selected_ids else (
                    (active_season == "All" or e["season"] == active_season) and bool(pseg.get("on", True))
                )
                crule = preset_rules.get(e["sig"], {})
                cpool = [
                    self._color_option_info(device_id, opt)
                    for opt in (crule.get("color_pool") or [])
                ]
                out.append(
                    {
                        "id": e["pid"],
                        "name": e["name"],
                        "season": e["season"],
                        "sig": e["sig"],
                        "source_ids": [e["pid"]],
                        "source_names": [e["name"]],
                        "dupe_count": 1,
                        "on": bool(pseg.get("on", True)),
                        "bri": int(pseg.get("bri", 255)),
                        "rev": bool(pseg.get("rev", False)),
                        "fx": int(pseg.get("fx", 0)),
                        "fx_name": pseg.get("fx_name", ""),
                        "pal": int(pseg.get("pal", 0)),
                        "pal_name": pseg.get("pal_name", ""),
                        "sx": int(pseg.get("sx", 128)),
                        "ix": int(pseg.get("ix", 128)),
                        "col": pseg.get("col", [[0, 0, 0]]),
                        "swatches": pseg.get("swatches") or resolve_swatch_colors(
                            int(pseg.get("pal", 0)),
                            str(pseg.get("fx_name", "")),
                            pseg.get("col", []),
                            snap.get("palx"),
                        ),
                        "color_pool": cpool,
                        "pinned": e["pinned"],
                        "in_pool": in_pool,
                        "is_last": rt.get("last_preset_id") == e["pid"],
                    }
                )
            return out

        # Dedupe by (season bucket when viewing all? No — dedupe identical effects across the visible set)
        groups: dict[str, dict[str, Any]] = {}
        order: list[str] = []
        for e in raw_entries:
            sig = e["sig"]
            pseg = e["pseg"]
            if sig not in groups:
                groups[sig] = {
                    "id": e["pid"],
                    "name": e["name"],
                    "season": e["season"],
                    "sig": sig,
                    "source_ids": [],
                    "source_names": [],
                    "seasons": [],
                    "on": bool(pseg.get("on", True)),
                    "bri": int(pseg.get("bri", 255)),
                    "rev": bool(pseg.get("rev", False)),
                    "fx": int(pseg.get("fx", 0)),
                    "fx_name": pseg.get("fx_name", ""),
                    "pal": int(pseg.get("pal", 0)),
                    "pal_name": pseg.get("pal_name", ""),
                    "sx": int(pseg.get("sx", 128)),
                    "ix": int(pseg.get("ix", 128)),
                    "col": pseg.get("col", [[0, 0, 0]]),
                    "swatches": pseg.get("swatches") or resolve_swatch_colors(
                        int(pseg.get("pal", 0)),
                        str(pseg.get("fx_name", "")),
                        pseg.get("col", []),
                        snap.get("palx"),
                    ),
                    "pinned": False,
                    "in_season": False,
                }
                order.append(sig)
            g = groups[sig]
            g["source_ids"].append(e["pid"])
            g["source_names"].append(e["name"])
            if e["season"] not in g["seasons"]:
                g["seasons"].append(e["season"])
            if e["pinned"]:
                g["pinned"] = True
                g["id"] = e["pid"]
            if active_season == "All" or e["season"] == active_season:
                g["in_season"] = True

        out = []
        for sig in order:
            g = groups[sig]
            crule = preset_rules.get(sig, {})
            g["dupe_count"] = len(g["source_ids"])
            g["color_pool"] = [
                self._color_option_info(device_id, opt)
                for opt in (crule.get("color_pool") or [])
            ]
            g["in_pool"] = g["pinned"] if selected_ids else (g["in_season"] and g["on"])
            g["is_last"] = (rt.get("last_sig") == sig) or (rt.get("last_preset_id") in g["source_ids"])
            if len(g["seasons"]) > 1:
                g["season"] = "Multi"
            g.pop("seasons", None)
            g.pop("in_season", None)
            out.append(g)
        return out

    def get_candidate_items(self, device_id: str, seg_id: int) -> list[dict[str, Any]]:
        """Return active rotation pool items (either Saved Looks or Live Preset looks)."""
        key = self._seg_key(device_id, seg_id)
        seg_cfg = self.config["segments"].get(key, {})
        active_season = self.config.get("active_season", "All")

        if seg_cfg.get("use_saved_looks"):
            saved = self.config.get("looks", {}).get(key, [])
            items: list[dict[str, Any]] = []
            for lk in saved:
                if not lk.get("enabled", True):
                    continue
                if active_season != "All" and lk.get("season") not in (active_season, "All", "Multi"):
                    continue
                items.append({"kind": "look", "id": lk["id"], "name": lk["name"], "sig": lk.get("sig", ""), "look": lk})
            return items

        grouped = self._build_grouped_preset_looks(
            device_id, seg_id, season=active_season, include_all_seasons=bool(seg_cfg.get("presets"))
        )
        return [
            {"kind": "preset", "id": g["id"], "name": g["name"], "sig": g["sig"], "group": g}
            for g in grouped
            if g["in_pool"]
        ]

    async def sync_device(self, device_id: str) -> dict[str, Any]:
        dev = self._get_device(device_id)
        if not dev:
            raise KeyError(f"Unknown device: {device_id}")
        try:
            snap = await fetch_device_snapshot(dev["ip"])
            self.snapshots[device_id] = snap
            self.errors.pop(device_id, None)
            self.last_sync[device_id] = time.time()
            changed = False
            for seg in snap["live_segments"]:
                key = self._seg_key(device_id, seg["id"])
                if key not in self.config["segments"]:
                    self._ensure_segment_config(device_id, seg)
                    changed = True
                self._get_rt(key)
            if changed:
                self.save_config()
            self._log(
                f"Synced {dev['name']} ({dev['ip']}): "
                f"{len(snap['live_segments'])} segments, {len(snap['presets'])} presets"
            )
            return snap
        except Exception as exc:
            self.errors[device_id] = str(exc)
            self._log(f"Sync failed for {dev['name']} ({dev['ip']}): {exc}", level="error")
            raise

    async def sync_all(self) -> dict[str, Any]:
        tasks = [self.sync_device(d["id"]) for d in self.config["devices"] if d.get("enabled", True)]
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        return self.get_status()

    def add_or_update_device(
        self, name: str, ip: str, device_id: str | None = None, enabled: bool = True
    ) -> dict[str, Any]:
        did = device_id or _slugify(name)
        existing = self._get_device(did)
        if existing:
            existing["name"] = name.strip()
            existing["ip"] = ip.strip()
            existing["enabled"] = bool(enabled)
            dev = existing
        else:
            dev = {"id": did, "name": name.strip(), "ip": ip.strip(), "enabled": bool(enabled)}
            self.config["devices"].append(dev)
        self.save_config()
        return dev

    def remove_device(self, device_id: str) -> None:
        self.config["devices"] = [d for d in self.config["devices"] if d["id"] != device_id]
        self.snapshots.pop(device_id, None)
        self.errors.pop(device_id, None)
        self.last_sync.pop(device_id, None)
        for store in (self.config["segments"], self.config.get("looks", {}), self.runtime):
            for k in [k for k in store if k.startswith(f"{device_id}:")]:
                store.pop(k, None)
        self.save_config()

    def update_segment_config(self, device_id: str, seg_id: int, updates: dict[str, Any]) -> dict[str, Any]:
        key = self._seg_key(device_id, seg_id)
        cfg = self.config["segments"].setdefault(key, _default_segment_cfg())
        allowed = {
            "enabled",
            "locked",
            "mode",
            "min_seconds",
            "max_seconds",
            "transition_ds",
            "keep_brightness",
            "keep_reverse",
            "dedupe",
            "use_saved_looks",
            "avoid_neighbor_colors",
            "neighbors",
            "palette_pool",
            "preset_color_rules",
            "presets",
            "source_segment_id",
        }
        for k, v in updates.items():
            if k in allowed:
                cfg[k] = v
        cfg["min_seconds"] = max(2, int(cfg.get("min_seconds", 15)))
        cfg["max_seconds"] = max(cfg["min_seconds"], int(cfg.get("max_seconds", 45)))
        cfg["transition_ds"] = max(0, min(255, int(cfg.get("transition_ds", 7))))
        if cfg.get("mode") not in ("shuffle", "sequential"):
            cfg["mode"] = "shuffle"
        self.save_config()
        if self.config.get("running"):
            if self.get_candidate_items(device_id, seg_id):
                self._schedule_segment(device_id, seg_id, delay_seconds=self._pick_delay(cfg))
            else:
                self._get_rt(key)["next_change_at"] = None
            self._wake_event.set()
        return cfg

    # ---------- Look Library ----------

    def capture_looks(
        self,
        device_id: str,
        seg_id: int,
        season: str | None = None,
        include_off: bool = False,
        switch_to_saved: bool = True,
    ) -> dict[str, Any]:
        """Capture unique segment looks from WLED presets into persistent Look Library."""
        snap = self.snapshots.get(device_id)
        if not snap:
            raise KeyError(f"Device not synced: {device_id}")
        key = self._seg_key(device_id, seg_id)
        seg_cfg = self.config["segments"].setdefault(key, _default_segment_cfg())
        active_season = season or self.config.get("active_season", "All")
        src_sid = str(
            seg_cfg["source_segment_id"]
            if seg_cfg.get("source_segment_id") is not None
            else seg_id
        )

        library: list[dict[str, Any]] = self.config.setdefault("looks", {}).setdefault(key, [])
        by_sig = {lk.get("sig"): lk for lk in library if lk.get("sig")}

        added = 0
        merged = 0
        for pid, preset in snap["presets"].items():
            if preset["season"] == "System":
                continue
            if active_season != "All" and preset["season"] != active_season:
                continue
            pseg = preset["segments"].get(src_sid)
            if not pseg:
                continue
            if not include_off and not pseg.get("on", True):
                continue
            sig = _sig_for_pseg(pseg)
            if sig in by_sig:
                existing = by_sig[sig]
                if preset["name"] not in existing.setdefault("sources", []):
                    existing["sources"].append(preset["name"])
                    merged += 1
                continue
            look = {
                "id": f"lk_{sig}_{int(time.time() * 1000) % 100000}",
                "sig": sig,
                "name": _auto_look_name(pseg),
                "season": preset["season"],
                "enabled": True,
                "on": bool(pseg.get("on", True)),
                "bri": int(pseg.get("bri", 255)),
                "rev": bool(pseg.get("rev", False)),
                "fx": int(pseg.get("fx", 0)),
                "fx_name": pseg.get("fx_name", ""),
                "pal": int(pseg.get("pal", 0)),
                "pal_name": pseg.get("pal_name", ""),
                "sx": int(pseg.get("sx", 128)),
                "ix": int(pseg.get("ix", 128)),
                "col": pseg.get("col", [[0, 0, 0]]),
                "swatches": pseg.get("swatches") or resolve_swatch_colors(
                    int(pseg.get("pal", 0)),
                    str(pseg.get("fx_name", "")),
                    pseg.get("col", []),
                    snap.get("palx"),
                ),
                "raw": dict(pseg.get("raw", {})),
                "sources": [preset["name"]],
            }
            library.append(look)
            by_sig[sig] = look
            added += 1

        if switch_to_saved and library:
            seg_cfg["use_saved_looks"] = True
        self.save_config()
        seg_name = next((s["name"] for s in snap["live_segments"] if s["id"] == seg_id), f"Seg {seg_id}")
        self._log(f"Captured looks for {seg_name}: +{added} new, {merged} merged ({len(library)} total)")
        return {"added": added, "merged": merged, "total": len(library)}

    def update_look(self, device_id: str, seg_id: int, look_id: str, updates: dict[str, Any]) -> dict[str, Any]:
        key = self._seg_key(device_id, seg_id)
        snap = self.snapshots.get(device_id)
        library = self.config.get("looks", {}).get(key, [])
        for lk in library:
            if lk["id"] == look_id:
                if "name" in updates and str(updates["name"]).strip():
                    lk["name"] = str(updates["name"]).strip()
                if "enabled" in updates:
                    lk["enabled"] = bool(updates["enabled"])
                if "season" in updates and str(updates["season"]).strip():
                    lk["season"] = str(updates["season"]).strip()
                raw = dict(lk.get("raw", {}))
                if "pal" in updates and updates["pal"] is not None:
                    pal_id = int(updates["pal"])
                    lk["pal"] = pal_id
                    raw["pal"] = pal_id
                    if snap and 0 <= pal_id < len(snap.get("palettes", [])):
                        lk["pal_name"] = snap["palettes"][pal_id]
                if "col" in updates and isinstance(updates["col"], list):
                    norm_col = [
                        [max(0, min(255, int(c[0]))), max(0, min(255, int(c[1]))), max(0, min(255, int(c[2])))]
                        for c in updates["col"][:3]
                        if isinstance(c, (list, tuple)) and len(c) >= 3
                    ]
                    while len(norm_col) < 3:
                        norm_col.append([0, 0, 0])
                    lk["col"] = norm_col
                    raw["col"] = norm_col
                if "rev" in updates and updates["rev"] is not None:
                    rev = bool(updates["rev"])
                    lk["rev"] = rev
                    raw["rev"] = rev
                if "sx" in updates and updates["sx"] is not None:
                    sx = max(0, min(255, int(updates["sx"])))
                    lk["sx"] = sx
                    raw["sx"] = sx
                if "ix" in updates and updates["ix"] is not None:
                    ix = max(0, min(255, int(updates["ix"])))
                    lk["ix"] = ix
                    raw["ix"] = ix
                if "color_pool" in updates and isinstance(updates["color_pool"], list):
                    lk["color_pool"] = updates["color_pool"]
                lk["raw"] = raw
                lk["sig"] = effect_signature(raw)
                lk["swatches"] = resolve_swatch_colors(
                    int(lk.get("pal", 0)),
                    str(lk.get("fx_name", "")),
                    lk.get("col", []),
                    snap.get("palx") if snap else None,
                )
                self.save_config()
                return lk
        raise KeyError(f"Look '{look_id}' not found")

    def duplicate_look(self, device_id: str, seg_id: int, look_id: str, new_name: str | None = None) -> dict[str, Any]:
        key = self._seg_key(device_id, seg_id)
        library = self.config.get("looks", {}).get(key, [])
        src = next((lk for lk in library if lk["id"] == look_id), None)
        if not src:
            raise KeyError(f"Look '{look_id}' not found")
        copy = json.loads(json.dumps(src))
        copy["id"] = f"lk_{src.get('sig', 'dup')}_{int(time.time() * 1000) % 1000000}"
        copy["name"] = (new_name or f"{src['name']} (copy)").strip()
        copy["enabled"] = True
        library.append(copy)
        self.save_config()
        return copy

    async def copy_look_to_segment(
        self,
        src_device_id: str,
        src_seg_id: int,
        look_id: str,
        dst_device_id: str,
        dst_seg_id: int,
        overrides: dict[str, Any] | None = None,
        apply_now: bool = False,
    ) -> dict[str, Any]:
        src_key = self._seg_key(src_device_id, src_seg_id)
        src_library = self.config.get("looks", {}).get(src_key, [])
        src = next((lk for lk in src_library if lk["id"] == look_id), None)
        if not src:
            raise KeyError(f"Look '{look_id}' not found")

        dst_dev = self._get_device(dst_device_id)
        dst_snap = self.snapshots.get(dst_device_id)
        if not dst_dev or not dst_snap:
            raise KeyError(f"Destination device not synced: {dst_device_id}")
        if not any(s["id"] == dst_seg_id for s in dst_snap.get("live_segments", [])):
            raise KeyError(f"Destination segment #{dst_seg_id} not found on {dst_dev['name']}")

        src_dev = self._get_device(src_device_id)
        src_snap = self.snapshots.get(src_device_id)
        src_seg_name = (
            next((s["name"] for s in src_snap["live_segments"] if s["id"] == src_seg_id), f"Seg {src_seg_id}")
            if src_snap
            else f"Seg {src_seg_id}"
        )
        dst_seg_name = next((s["name"] for s in dst_snap["live_segments"] if s["id"] == dst_seg_id), f"Seg {dst_seg_id}")

        copy = json.loads(json.dumps(src))
        updates = overrides or {}
        if "name" in updates and str(updates["name"]).strip():
            copy["name"] = str(updates["name"]).strip()
        if "season" in updates and str(updates["season"]).strip():
            copy["season"] = str(updates["season"]).strip()
        raw = dict(copy.get("raw", {}))
        if "pal" in updates and updates["pal"] is not None:
            pal_id = int(updates["pal"])
            copy["pal"] = pal_id
            raw["pal"] = pal_id
            if 0 <= pal_id < len(dst_snap.get("palettes", [])):
                copy["pal_name"] = dst_snap["palettes"][pal_id]
        if "col" in updates and isinstance(updates["col"], list):
            norm_col = [
                [max(0, min(255, int(c[0]))), max(0, min(255, int(c[1]))), max(0, min(255, int(c[2])))]
                for c in updates["col"][:3]
                if isinstance(c, (list, tuple)) and len(c) >= 3
            ]
            while len(norm_col) < 3:
                norm_col.append([0, 0, 0])
            copy["col"] = norm_col
            raw["col"] = norm_col
        if "rev" in updates and updates["rev"] is not None:
            rev = bool(updates["rev"])
            copy["rev"] = rev
            raw["rev"] = rev
        if "sx" in updates and updates["sx"] is not None:
            sx = max(0, min(255, int(updates["sx"])))
            copy["sx"] = sx
            raw["sx"] = sx
        if "ix" in updates and updates["ix"] is not None:
            ix = max(0, min(255, int(updates["ix"])))
            copy["ix"] = ix
            raw["ix"] = ix
        if "color_pool" in updates and isinstance(updates["color_pool"], list):
            copy["color_pool"] = list(updates["color_pool"])

        copy["raw"] = raw
        copy["sig"] = effect_signature(raw)
        copy["swatches"] = resolve_swatch_colors(
            int(copy.get("pal", 0)),
            str(copy.get("fx_name", "")),
            copy.get("col", []),
            dst_snap.get("palx"),
        )
        # Re-map effect name if crossing WLED versions (e.g. 0.15.x <-> 16.0.x)
        fx_id = int(copy.get("fx", 0))
        if 0 <= fx_id < len(dst_snap.get("effects", [])):
            copy["fx_name"] = dst_snap["effects"][fx_id]
        copy["id"] = f"lk_{copy['sig']}_{int(time.time() * 1000) % 1000000}"
        copy["enabled"] = True
        origin_tag = (
            f"from {src_seg_name}"
            if src_device_id == dst_device_id
            else f"from {src_dev['name'] if src_dev else src_device_id} / {src_seg_name}"
        )
        copy["sources"] = [origin_tag]

        dst_key = self._seg_key(dst_device_id, dst_seg_id)
        self.config.setdefault("looks", {}).setdefault(dst_key, []).append(copy)
        # Ensure destination segment exists in config
        self.config["segments"].setdefault(dst_key, _default_segment_cfg())
        self.save_config()
        self._log(f"Copied look '{copy['name']}' {origin_tag} -> {dst_dev['name']} / {dst_seg_name}")

        applied = None
        if apply_now:
            applied = await self.apply_saved_look(dst_device_id, dst_seg_id, copy["id"], auto_color_pool=True)
        return {"look": copy, "applied": applied}

    # ---------- Color Pool & Neighbor Avoidance ----------

    def _resolve_neighbor_keys(self, device_id: str, seg_id: int) -> list[str]:
        """Return neighbor keys ('device_id:seg_id') — explicit list or auto by LED strip order."""
        key = self._seg_key(device_id, seg_id)
        seg_cfg = self.config["segments"].get(key, {})
        explicit = seg_cfg.get("neighbors") or []
        if explicit:
            return [str(x) for x in explicit if str(x) != key]

        snap = self.snapshots.get(device_id)
        if not snap:
            return []
        # Consider active/lit segments (or cycling segments) sorted by physical start LED
        active = []
        for s in snap["live_segments"]:
            s_cfg = self.config["segments"].get(self._seg_key(device_id, s["id"]), {})
            if s["id"] == seg_id or s.get("on") or s_cfg.get("enabled"):
                active.append(s)
        active.sort(key=lambda s: (int(s.get("start", 0)), int(s.get("stop", 0)), int(s["id"])))
        idx = next((i for i, s in enumerate(active) if s["id"] == seg_id), None)
        if idx is None:
            return []
        neighbors: list[str] = []
        if idx > 0:
            neighbors.append(self._seg_key(device_id, active[idx - 1]["id"]))
        if idx + 1 < len(active):
            neighbors.append(self._seg_key(device_id, active[idx + 1]["id"]))
        return neighbors

    def _color_option_info(self, device_id: str, opt: dict[str, Any]) -> dict[str, Any]:
        snap = self.snapshots.get(device_id)
        pal_id = int(opt.get("pal", 0))
        pal_name = (
            snap["palettes"][pal_id]
            if snap and 0 <= pal_id < len(snap.get("palettes", []))
            else str(opt.get("name") or f"Pal {pal_id}")
        )
        col = opt.get("col") or [[0, 0, 0], [0, 0, 0], [0, 0, 0]]
        swatches = resolve_swatch_colors(pal_id, "", col, snap.get("palx") if snap else None)
        fam = classify_color_family(pal_id, pal_name if opt.get("type") == "palette" else str(opt.get("name", "")), swatches)
        raw_bri = opt.get("bri")
        bri = max(1, min(255, int(raw_bri))) if raw_bri not in (None, "") else None
        return {
            **opt,
            "pal": pal_id,
            "pal_name": pal_name,
            "col": col,
            "bri": bri,
            "swatches": swatches,
            "family": fam["family"],
            "is_solid": fam["is_solid"],
        }

    def _neighbor_color_infos(self, device_id: str, seg_id: int) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for nkey in self._resolve_neighbor_keys(device_id, seg_id):
            if ":" not in nkey:
                continue
            ndid, nsid_s = nkey.split(":", 1)
            if not nsid_s.isdigit():
                continue
            nsid = int(nsid_s)
            nsnap = self.snapshots.get(ndid)
            if not nsnap:
                continue
            nseg = next((s for s in nsnap["live_segments"] if s["id"] == nsid), None)
            if not nseg:
                continue
            swatches = nseg.get("swatches") or resolve_swatch_colors(
                int(nseg.get("pal", 0)),
                str(nseg.get("fx_name", "")),
                nseg.get("col", []),
                nsnap.get("palx"),
            )
            fam = classify_color_family(int(nseg.get("pal", 0)), str(nseg.get("pal_name", "")), swatches)
            out.append(
                {
                    "key": nkey,
                    "name": nseg.get("name", f"Seg {nsid}"),
                    "pal": int(nseg.get("pal", 0)),
                    "family": fam["family"],
                    "is_solid": fam["is_solid"],
                    "col0": (nseg.get("col") or [[0, 0, 0]])[0],
                }
            )
        return out

    def set_preset_color_rule(
        self,
        device_id: str,
        seg_id: int,
        sig: str,
        color_pool: list[dict[str, Any]],
    ) -> dict[str, Any]:
        key = self._seg_key(device_id, seg_id)
        cfg = self.config["segments"].setdefault(key, _default_segment_cfg())
        rules = cfg.setdefault("preset_color_rules", {})
        rules[sig] = {"color_pool": list(color_pool)}
        self.save_config()
        return rules[sig]

    def _choose_color_option(
        self,
        device_id: str,
        seg_id: int,
        raw_pool: list[dict[str, Any]] | None = None,
        bag_key: str | None = None,
    ) -> dict[str, Any] | None:
        if not raw_pool:
            return None
        key = self._seg_key(device_id, seg_id)
        seg_cfg = self.config["segments"].get(key, {})
        pool = [self._color_option_info(device_id, opt) for opt in raw_pool]
        rt = self._get_rt(key)
        last_cid = rt.get("last_color_id")
        avoid_neighbors = bool(seg_cfg.get("avoid_neighbor_colors", True))
        neighbors = self._neighbor_color_infos(device_id, seg_id) if avoid_neighbors else []

        def conflicts_neighbor(opt: dict[str, Any]) -> bool:
            for nb in neighbors:
                # Avoid identical palette ID for built-in palettes (>= 6)
                if opt["pal"] >= 6 and nb["pal"] == opt["pal"]:
                    return True
                # Avoid same solid color family on neighboring segments (e.g. red next to red, green next to green)
                if opt["is_solid"] and nb["is_solid"] and opt["family"] == nb["family"] and opt["family"] not in ("none", "off"):
                    return True
            return False

        # Per-look/preset color shuffle bag so every pool color plays evenly (±1)
        by_id = {str(o.get("id")): o for o in pool}
        cbags = rt.setdefault("color_bags", {})
        bkey = str(bag_key or "__default__")
        bag = [cid for cid in (cbags.get(bkey) or []) if cid in by_id]
        if not bag:
            bag = list(by_id.keys())
            random.shuffle(bag)
            if len(bag) > 1 and bag[0] == last_cid:
                swap_idx = random.randint(1, len(bag) - 1)
                bag[0], bag[swap_idx] = bag[swap_idx], bag[0]

        # Pick first non-conflicting color in the bag (conflicting ones stay queued!)
        for idx, cid in enumerate(bag):
            opt = by_id[cid]
            if not conflicts_neighbor(opt):
                bag.pop(idx)
                cbags[bkey] = bag
                return opt

        # Every remaining color in the bag conflicts: try any safe color from the full pool
        safe = [o for o in pool if not conflicts_neighbor(o)]
        no_repeat_safe = [o for o in safe if o.get("id") != last_cid] if len(safe) > 1 else safe
        if no_repeat_safe:
            cbags[bkey] = bag
            return random.choice(no_repeat_safe)
        if safe:
            cbags[bkey] = bag
            return random.choice(safe)

        # Fallback: relax neighbor check and advance bag cleanly
        chosen_id = bag.pop(0)
        cbags[bkey] = bag
        return by_id[chosen_id]

    def _apply_color_override_to_patch(
        self, patch: dict[str, Any], color_opt: dict[str, Any]
    ) -> dict[str, Any]:
        merged = dict(patch)
        merged["pal"] = int(color_opt["pal"])
        if color_opt.get("type") == "color" or int(color_opt["pal"]) in (0, 2, 3, 4, 5):
            merged["col"] = color_opt["col"]
        if color_opt.get("bri") not in (None, ""):
            merged["bri"] = max(1, min(255, int(color_opt["bri"])))
        return merged

    async def step_color_only(self, device_id: str, seg_id: int) -> dict[str, Any] | None:
        dev = self._get_device(device_id)
        snap = self.snapshots.get(device_id)
        if not dev or not snap:
            raise KeyError(f"Device not synced: {device_id}")
        key = self._seg_key(device_id, seg_id)
        rt = self._get_rt(key)
        # Use active/last look or preset's own color pool
        raw_pool: list[dict[str, Any]] = []
        last_id = rt.get("last_id")
        bag_key = None
        if last_id:
            lk = next((x for x in self.config.get("looks", {}).get(key, []) if x["id"] == last_id), None)
            if lk:
                raw_pool = lk.get("color_pool") or []
                bag_key = lk["id"]
        if not raw_pool and rt.get("last_sig"):
            seg_cfg = self.config["segments"].get(key, {})
            raw_pool = (seg_cfg.get("preset_color_rules") or {}).get(rt["last_sig"], {}).get("color_pool") or []
            bag_key = f"preset:{rt['last_sig']}"
        color_opt = self._choose_color_option(device_id, seg_id, raw_pool=raw_pool, bag_key=bag_key)
        if not color_opt:
            return None
        key = self._seg_key(device_id, seg_id)
        seg_cfg = self.config["segments"].get(key, {})
        tr_ds = int(seg_cfg.get("transition_ds", 7))
        patch = self._apply_color_override_to_patch({"id": int(seg_id)}, color_opt)
        async with self._get_lock(device_id):
            resp = await post_segment_patch(dev["ip"], patch, transition_ds=tr_ds, ensure_power_on=False)
            await asyncio.sleep(0.12)
        for live in snap["live_segments"]:
            if live["id"] == seg_id:
                live["pal"] = int(color_opt["pal"])
                live["pal_name"] = color_opt["pal_name"]
                if "col" in patch:
                    live["col"] = patch["col"]
                if "bri" in patch:
                    live["bri"] = int(patch["bri"])
                live["swatches"] = color_opt["swatches"]
                break
        snap["pl"] = -1
        rt = self._get_rt(key)
        rt["last_color_id"] = color_opt.get("id")
        rt["last_color_name"] = color_opt.get("name") or color_opt["pal_name"]
        seg_name = next((s["name"] for s in snap["live_segments"] if s["id"] == seg_id), f"Seg {seg_id}")
        bri_note = f" @ bri {patch['bri']}" if "bri" in patch else ""
        self._log(f"{dev['name']} / {seg_name} color -> {rt['last_color_name']}{bri_note}")
        return {"success": bool(resp.get("success", True)), "color": rt["last_color_name"], "patch": patch}

    def delete_look(self, device_id: str, seg_id: int, look_id: str) -> None:
        key = self._seg_key(device_id, seg_id)
        library = self.config.get("looks", {}).get(key, [])
        self.config.setdefault("looks", {})[key] = [lk for lk in library if lk["id"] != look_id]
        self.save_config()

    async def apply_saved_look(
        self,
        device_id: str,
        seg_id: int,
        look_id: str,
        keep_brightness: bool | None = None,
        transition_ds: int | None = None,
        color_override: dict[str, Any] | None = None,
        auto_color_pool: bool = False,
    ) -> dict[str, Any]:
        dev = self._get_device(device_id)
        snap = self.snapshots.get(device_id)
        if not dev or not snap:
            raise KeyError(f"Device not synced: {device_id}")
        key = self._seg_key(device_id, seg_id)
        library = self.config.get("looks", {}).get(key, [])
        look = next((lk for lk in library if lk["id"] == look_id), None)
        if not look:
            raise KeyError(f"Look '{look_id}' not found")

        if color_override is None and auto_color_pool:
            color_override = self._choose_color_option(
                device_id, seg_id, raw_pool=look.get("color_pool") or None, bag_key=look["id"]
            )

        seg_cfg = self.config["segments"].get(key, {})
        keep_bri = bool(seg_cfg.get("keep_brightness", True) if keep_brightness is None else keep_brightness)
        keep_rev = bool(seg_cfg.get("keep_reverse", False))
        tr_ds = int(seg_cfg.get("transition_ds", 7) if transition_ds is None else transition_ds)
        patch = build_segment_patch(seg_id, look, keep_brightness=keep_bri, keep_reverse=keep_rev, turn_on=True)
        effective_look = dict(look)
        if color_override:
            patch = self._apply_color_override_to_patch(patch, color_override)
            effective_look["pal"] = int(color_override["pal"])
            effective_look["pal_name"] = color_override["pal_name"]
            if "col" in patch:
                effective_look["col"] = patch["col"]
            if "bri" in patch:
                effective_look["bri"] = int(patch["bri"])
            effective_look["swatches"] = color_override["swatches"]

        async with self._get_lock(device_id):
            resp = await post_segment_patch(
                dev["ip"],
                patch,
                transition_ds=tr_ds,
                ensure_power_on=not snap.get("on", True),
            )
            await asyncio.sleep(0.12)

        self._update_cached_live(snap, seg_id, effective_look, keep_bri and ("bri" not in patch), keep_rev)
        rt = self._get_rt(key)
        rt["last_id"] = look["id"]
        rt["last_sig"] = look.get("sig")
        color_suffix = f" · {color_override.get('name') or color_override['pal_name']}" if color_override else ""
        rt["last_label"] = f"{look['name']}{color_suffix}"
        rt["last_preset_id"] = None
        rt["last_preset_name"] = rt["last_label"]
        if color_override:
            rt["last_color_id"] = color_override.get("id")
            rt["last_color_name"] = color_override.get("name") or color_override["pal_name"]
        seg_name = next((s["name"] for s in snap["live_segments"] if s["id"] == seg_id), f"Seg {seg_id}")
        bri_note = f" @ bri {patch['bri']}" if "bri" in patch else ""
        self._log(f"{dev['name']} / {seg_name} -> {rt['last_label']}{bri_note} (saved look)")
        return {"success": bool(resp.get("success", True)), "preset": rt["last_label"], "effect": look["fx_name"], "patch": patch}

    # ---------- Scheduling & Applying ----------

    def _update_cached_live(
        self, snap: dict[str, Any], seg_id: int, pseg: dict[str, Any], keep_bri: bool, keep_rev: bool = False
    ) -> None:
        for live in snap["live_segments"]:
            if live["id"] == seg_id:
                live["on"] = True
                live["fx"] = pseg["fx"]
                live["fx_name"] = pseg["fx_name"]
                live["pal"] = pseg["pal"]
                live["pal_name"] = pseg["pal_name"]
                live["sx"] = pseg["sx"]
                live["ix"] = pseg["ix"]
                live["col"] = pseg["col"]
                live["swatches"] = pseg.get("swatches") or resolve_swatch_colors(
                    int(pseg["pal"]),
                    str(pseg.get("fx_name", "")),
                    pseg.get("col", []),
                    snap.get("palx"),
                )
                if not keep_bri and "bri" in pseg:
                    live["bri"] = pseg["bri"]
                if not keep_rev and "rev" in pseg:
                    live["rev"] = bool(pseg["rev"])
                break
        snap["on"] = True
        snap["pl"] = -1

    async def set_segment_reverse(self, device_id: str, seg_id: int, rev: bool) -> dict[str, Any]:
        dev = self._get_device(device_id)
        snap = self.snapshots.get(device_id)
        if not dev or not snap:
            raise KeyError(f"Device not synced: {device_id}")
        async with self._get_lock(device_id):
            resp = await post_segment_reverse(dev["ip"], seg_id, rev)
        for live in snap["live_segments"]:
            if live["id"] == seg_id:
                live["rev"] = bool(rev)
                break
        snap["pl"] = -1
        seg_name = next((s["name"] for s in snap["live_segments"] if s["id"] == seg_id), f"Seg {seg_id}")
        self._log(f"{dev['name']} / {seg_name} -> reverse={'on' if rev else 'off'}")
        return {"success": bool(resp.get("success", True)), "rev": bool(rev)}

    def _pick_delay(self, seg_cfg: dict[str, Any]) -> float:
        lo = float(seg_cfg.get("min_seconds", 15))
        hi = float(seg_cfg.get("max_seconds", 45))
        return random.uniform(lo, max(lo, hi))

    def _schedule_segment(self, device_id: str, seg_id: int, delay_seconds: float) -> None:
        rt = self._get_rt(self._seg_key(device_id, seg_id))
        rt["next_change_at"] = time.time() + delay_seconds

    async def apply_preset_to_segment(
        self,
        device_id: str,
        seg_id: int,
        preset_ref: str,
        source_segment_id: int | None = None,
        keep_brightness: bool | None = None,
        transition_ds: int | None = None,
        color_override: dict[str, Any] | None = None,
        auto_color_pool: bool = False,
    ) -> dict[str, Any]:
        dev = self._get_device(device_id)
        snap = self.snapshots.get(device_id)
        if not dev or not snap:
            raise KeyError(f"Device not synced: {device_id}")

        preset = snap["presets"].get(str(preset_ref))
        if not preset:
            for p in snap["presets"].values():
                if p["name"].lower() == str(preset_ref).strip().lower():
                    preset = p
                    break
        if not preset:
            raise KeyError(f"Preset '{preset_ref}' not found on {dev['name']}")

        key = self._seg_key(device_id, seg_id)
        seg_cfg = self.config["segments"].get(key, {})
        src_sid = str(
            source_segment_id
            if source_segment_id is not None
            else (seg_cfg["source_segment_id"] if seg_cfg.get("source_segment_id") is not None else seg_id)
        )
        pseg = preset["segments"].get(src_sid)
        if not pseg:
            raise KeyError(f"Segment {src_sid} not found in preset '{preset['name']}'")

        if color_override is None and auto_color_pool:
            sig = _sig_for_pseg(pseg)
            raw_pool = (seg_cfg.get("preset_color_rules") or {}).get(sig, {}).get("color_pool") or None
            color_override = self._choose_color_option(device_id, seg_id, raw_pool=raw_pool, bag_key=f"preset:{sig}")

        keep_bri = bool(seg_cfg.get("keep_brightness", True) if keep_brightness is None else keep_brightness)
        keep_rev = bool(seg_cfg.get("keep_reverse", False))
        tr_ds = int(seg_cfg.get("transition_ds", 7) if transition_ds is None else transition_ds)
        patch = build_segment_patch(seg_id, pseg, keep_brightness=keep_bri, keep_reverse=keep_rev, turn_on=True)
        effective_pseg = dict(pseg)
        if color_override:
            patch = self._apply_color_override_to_patch(patch, color_override)
            effective_pseg["pal"] = int(color_override["pal"])
            effective_pseg["pal_name"] = color_override["pal_name"]
            if "col" in patch:
                effective_pseg["col"] = patch["col"]
            if "bri" in patch:
                effective_pseg["bri"] = int(patch["bri"])
            effective_pseg["swatches"] = color_override["swatches"]

        async with self._get_lock(device_id):
            resp = await post_segment_patch(
                dev["ip"],
                patch,
                transition_ds=tr_ds,
                ensure_power_on=not snap.get("on", True),
            )
            await asyncio.sleep(0.12)

        self._update_cached_live(snap, seg_id, effective_pseg, keep_bri and ("bri" not in patch), keep_rev)
        rt = self._get_rt(key)
        rt["last_id"] = preset["id"]
        rt["last_sig"] = _sig_for_pseg(pseg)
        color_suffix = f" · {color_override.get('name') or color_override['pal_name']}" if color_override else ""
        rt["last_label"] = f"{preset['name']}{color_suffix}"
        rt["last_preset_id"] = preset["id"]
        rt["last_preset_name"] = rt["last_label"]
        if color_override:
            rt["last_color_id"] = color_override.get("id")
            rt["last_color_name"] = color_override.get("name") or color_override["pal_name"]
        seg_name = next((s["name"] for s in snap["live_segments"] if s["id"] == seg_id), f"Seg {seg_id}")
        bri_note = f" @ bri {patch['bri']}" if "bri" in patch else ""
        self._log(f"{dev['name']} / {seg_name} -> {rt['last_label']}{bri_note} ({pseg['fx_name']})")
        return {"success": bool(resp.get("success", True)), "preset": rt["last_label"], "effect": pseg["fx_name"], "patch": patch}

    async def step_segment(self, device_id: str, seg_id: int) -> dict[str, Any] | None:
        key = self._seg_key(device_id, seg_id)
        seg_cfg = self.config["segments"].get(key, {})
        candidates = self.get_candidate_items(device_id, seg_id)
        if not candidates:
            return None

        rt = self._get_rt(key)
        prev_seq_index = rt.get("seq_index", 0)
        prev_shuffle_bag = list(rt.get("shuffle_bag") or [])
        prev_color_bags = {k: list(v) for k, v in (rt.get("color_bags") or {}).items()}
        if seg_cfg.get("mode", "shuffle") == "sequential":
            idx = int(rt.get("seq_index", 0)) % len(candidates)
            choice = candidates[idx]
            rt["seq_index"] = (idx + 1) % len(candidates)
        else:
            # True shuffle bag: play every included item once in random order before reshuffling
            by_id = {c["id"]: c for c in candidates}
            last_id = rt.get("last_id")
            bag = [cid for cid in (rt.get("shuffle_bag") or []) if cid in by_id]
            if not bag:
                bag = list(by_id.keys())
                random.shuffle(bag)
                # Avoid starting a new round with the exact item that ended the last round
                if len(bag) > 1 and bag[0] == last_id:
                    swap_idx = random.randint(1, len(bag) - 1)
                    bag[0], bag[swap_idx] = bag[swap_idx], bag[0]
            next_id = bag.pop(0)
            rt["shuffle_bag"] = bag
            choice = by_id[next_id]

        try:
            if choice["kind"] == "look":
                lk = choice["look"]
                color_override = self._choose_color_option(
                    device_id,
                    seg_id,
                    raw_pool=lk.get("color_pool") or None,
                    bag_key=lk["id"],
                )
                result = await self.apply_saved_look(device_id, seg_id, choice["id"], color_override=color_override)
            else:
                grp = choice["group"]
                color_override = self._choose_color_option(
                    device_id,
                    seg_id,
                    raw_pool=grp.get("color_pool") or None,
                    bag_key=f"preset:{grp.get('sig', choice['id'])}",
                )
                result = await self.apply_preset_to_segment(device_id, seg_id, choice["id"], color_override=color_override)
        except Exception:
            # Restore bags/index so a dropped packet or reboot never skips a look or color
            rt["seq_index"] = prev_seq_index
            rt["shuffle_bag"] = prev_shuffle_bag
            rt["color_bags"] = prev_color_bags
            raise

        if self.config.get("running"):
            self._schedule_segment(device_id, seg_id, self._pick_delay(seg_cfg))
        return result

    async def solo_segment(self, device_id: str, seg_id: int, step_immediately: bool = True) -> None:
        """Disable cycling on all other segments and start cycling only (device_id, seg_id)."""
        target_key = self._seg_key(device_id, seg_id)
        for dev in self.config["devices"]:
            snap = self.snapshots.get(dev["id"])
            if not snap:
                continue
            for seg in snap["live_segments"]:
                cfg = self._ensure_segment_config(dev["id"], seg)
                k = self._seg_key(dev["id"], seg["id"])
                if k == target_key:
                    cfg["enabled"] = True
                    cfg["locked"] = False
                else:
                    cfg["enabled"] = False
                    self._get_rt(k)["next_change_at"] = None
        self.config["running"] = True
        self.save_config()
        rt = self._get_rt(target_key)
        cfg = self.config["segments"].get(target_key, _default_segment_cfg(True))
        rt["next_change_at"] = time.time() + (0.0 if step_immediately else self._pick_delay(cfg))
        self._log(f"Solo cycling {device_id} segment #{seg_id}")
        self._wake_event.set()

    async def shuffle_all(self) -> list[dict[str, Any]]:
        results: list[dict[str, Any]] = []
        for dev in self.config["devices"]:
            if not dev.get("enabled", True):
                continue
            snap = self.snapshots.get(dev["id"])
            if not snap:
                continue
            for seg in snap["live_segments"]:
                cfg = self._ensure_segment_config(dev["id"], seg)
                if not cfg.get("enabled") or cfg.get("locked"):
                    continue
                try:
                    res = await self.step_segment(dev["id"], seg["id"])
                    if res:
                        results.append({"device_id": dev["id"], "seg_id": seg["id"], **res})
                except Exception as exc:
                    self._log(f"Shuffle failed on {dev['name']} seg {seg['id']}: {exc}", level="error")
        return results

    def set_season(self, season: str) -> None:
        self.config["active_season"] = season
        self.save_config()
        self._log(f"Active season set to {season}")
        if self.config.get("running"):
            self._wake_event.set()

    async def start(self, season: str | None = None, step_immediately: bool = True) -> None:
        if season:
            self.config["active_season"] = season
        self.config["running"] = True
        self.save_config()
        self._log(f"Mixer started (season: {self.config['active_season']})")
        missing = [
            d["id"]
            for d in self.config["devices"]
            if d.get("enabled", True)
            and (not self.snapshots.get(d["id"]) or not self.snapshots[d["id"]].get("live_segments"))
        ]
        if missing:
            await asyncio.gather(*[self.sync_device(did) for did in missing], return_exceptions=True)
        now = time.time()
        for dev in self.config["devices"]:
            if not dev.get("enabled", True):
                continue
            snap = self.snapshots.get(dev["id"])
            if not snap:
                continue
            for seg in snap["live_segments"]:
                cfg = self._ensure_segment_config(dev["id"], seg)
                if cfg.get("enabled") and not cfg.get("locked"):
                    delay = 0.0 if step_immediately else self._pick_delay(cfg)
                    self._get_rt(self._seg_key(dev["id"], seg["id"]))["next_change_at"] = now + delay
        self._wake_event.set()

    async def stop(self, turn_off: bool = False) -> None:
        self.config["running"] = False
        self.save_config()
        for rt in self.runtime.values():
            rt["next_change_at"] = None
        self._wake_event.set()
        self._log(f"Mixer stopped (turn_off={turn_off})")
        if turn_off:
            for dev in self.config["devices"]:
                if not dev.get("enabled", True):
                    continue
                snap = self.snapshots.get(dev["id"])
                off_pid = None
                if snap:
                    for pid, p in snap["presets"].items():
                        if p["name"].lower() in ("off", "solid - off"):
                            off_pid = int(pid)
                            break
                try:
                    async with self._get_lock(dev["id"]):
                        await post_power(dev["ip"], on=False, off_preset_id=off_pid)
                    if snap:
                        snap["on"] = False
                except Exception as exc:
                    self._log(f"Power off failed for {dev['name']}: {exc}", level="error")

    async def start_background_loop(self) -> None:
        if self._loop_task is None or self._loop_task.done():
            self._loop_task = asyncio.create_task(self._scheduler_loop())

    async def stop_background_loop(self) -> None:
        if self._loop_task and not self._loop_task.done():
            self._loop_task.cancel()
            try:
                await self._loop_task
            except asyncio.CancelledError:
                pass

    async def _scheduler_loop(self) -> None:
        while True:
            self._wake_event.clear()
            if not self.config.get("running"):
                await self._wake_event.wait()
                continue

            now = time.time()
            next_due: float | None = None

            for dev in list(self.config["devices"]):
                if not dev.get("enabled", True):
                    continue
                if dev["id"] in self._needs_resync or not self.snapshots.get(dev["id"]) or not self.snapshots[dev["id"]].get("live_segments"):
                    last_try = self._resync_attempted_at.get(dev["id"], 0.0)
                    if dev["id"] in self._needs_resync or (now - last_try >= 15.0):
                        self._resync_attempted_at[dev["id"]] = now
                        try:
                            await self.sync_device(dev["id"])
                            self._needs_resync.discard(dev["id"])
                            self._log(f"Re-synced {dev['name']} cleanly")
                        except Exception:
                            if not self.snapshots.get(dev["id"]):
                                continue
                snap = self.snapshots.get(dev["id"])
                if not snap:
                    continue
                for seg in snap["live_segments"]:
                    sid = seg["id"]
                    key = self._seg_key(dev["id"], sid)
                    cfg = self._ensure_segment_config(dev["id"], seg)
                    if not cfg.get("enabled") or cfg.get("locked"):
                        continue
                    rt = self._get_rt(key)
                    due = rt.get("next_change_at")
                    if due is None:
                        if not self.get_candidate_items(dev["id"], sid):
                            continue
                        due = now + self._pick_delay(cfg)
                        rt["next_change_at"] = due
                    if due <= now:
                        try:
                            res = await self.step_segment(dev["id"], sid)
                            if res is None:
                                # No eligible items in pool: clear timer instead of spinning at 0s
                                rt["next_change_at"] = None
                                continue
                        except Exception as exc:
                            self._log(f"Timer step failed on {dev['name']} seg {sid}: {exc}", level="error")
                            self._needs_resync.add(dev["id"])
                            rt["next_change_at"] = time.time() + max(10.0, float(cfg.get("min_seconds", 15)))
                        due = rt.get("next_change_at")
                    if due is not None:
                        next_due = due if next_due is None else min(next_due, due)

            wait_s = 1.0 if next_due is None else max(0.2, min(5.0, next_due - time.time()))
            try:
                await asyncio.wait_for(self._wake_event.wait(), timeout=wait_s)
            except asyncio.TimeoutError:
                pass

    def get_status(self) -> dict[str, Any]:
        devices_out: list[dict[str, Any]] = []
        seasons: set[str] = {"Xmas", "Halloween", "Fall"}

        for dev in self.config["devices"]:
            did = dev["id"]
            snap = self.snapshots.get(did)
            segs_out: list[dict[str, Any]] = []
            presets_out: list[dict[str, Any]] = []

            if snap:
                for pid, p in snap["presets"].items():
                    if p["season"] != "System":
                        seasons.add(p["season"])
                        presets_out.append(
                            {
                                "id": pid,
                                "name": p["name"],
                                "season": p["season"],
                                "segment_ids": sorted(int(k) for k in p["segments"].keys()),
                            }
                        )
                for seg in snap["live_segments"]:
                    sid = seg["id"]
                    key = self._seg_key(did, sid)
                    cfg = self._ensure_segment_config(did, seg)
                    rt = self._get_rt(key)
                    candidates = self.get_candidate_items(did, sid)
                    preset_looks = self._build_grouped_preset_looks(
                        did, sid, include_all_seasons=True
                    )
                    saved_looks = []
                    for lk in self.config.get("looks", {}).get(key, []):
                        saved_looks.append(
                            {
                                "id": lk["id"],
                                "name": lk["name"],
                                "season": lk.get("season", "All"),
                                "sig": lk.get("sig", ""),
                                "enabled": bool(lk.get("enabled", True)),
                                "on": bool(lk.get("on", True)),
                                "bri": int(lk.get("bri", 255)),
                                "rev": bool(lk.get("rev", lk.get("raw", {}).get("rev", False))),
                                "fx": int(lk.get("fx", 0)),
                                "fx_name": lk.get("fx_name", ""),
                                "pal": int(lk.get("pal", 0)),
                                "pal_name": lk.get("pal_name", ""),
                                "sx": int(lk.get("sx", 128)),
                                "ix": int(lk.get("ix", 128)),
                                "col": lk.get("col", [[0, 0, 0]]),
                                "swatches": resolve_swatch_colors(
                                    int(lk.get("pal", 0)),
                                    str(lk.get("fx_name", "")),
                                    lk.get("col", []),
                                    snap.get("palx"),
                                ),
                                "sources": lk.get("sources", []),
                                "color_pool": [
                                    self._color_option_info(did, opt)
                                    for opt in (lk.get("color_pool") or [])
                                ],
                                "is_last": rt.get("last_id") == lk["id"],
                            }
                        )
                    segs_out.append(
                        {
                            "live": seg,
                            "config": cfg,
                            "runtime": rt,
                            "candidate_count": len(candidates),
                            "candidate_names": [c["name"] for c in candidates],
                            "preset_looks": preset_looks,
                            "saved_looks": saved_looks,
                            "palette_pool_resolved": [
                                self._color_option_info(did, opt) for opt in (cfg.get("palette_pool") or [])
                            ],
                            "neighbor_infos": self._neighbor_color_infos(did, sid),
                        }
                    )

            palettes_out: list[dict[str, Any]] = []
            if snap:
                if "palettes_out" in snap:
                    palettes_out = snap["palettes_out"]
                else:
                    for pal_id, pal_name in enumerate(snap.get("palettes", [])):
                        sw = resolve_swatch_colors(pal_id, "", [], snap.get("palx")) if pal_id >= 6 or pal_id == 1 else []
                        fam = classify_color_family(pal_id, pal_name, sw)
                        palettes_out.append(
                            {
                                "id": pal_id,
                                "name": pal_name,
                                "swatches": sw,
                                "family": fam["family"],
                                "is_solid": fam["is_solid"],
                            }
                        )

            devices_out.append(
                {
                    "id": did,
                    "name": dev["name"],
                    "ip": dev["ip"],
                    "enabled": bool(dev.get("enabled", True)),
                    "online": snap is not None and did not in self.errors,
                    "error": self.errors.get(did),
                    "last_sync": self.last_sync.get(did),
                    "version": snap["version"] if snap else None,
                    "led_count": snap["led_count"] if snap else None,
                    "on": snap["on"] if snap else None,
                    "bri": snap["bri"] if snap else None,
                    "pl": snap["pl"] if snap else None,
                    "presets": presets_out,
                    "palettes": palettes_out,
                    "segments": segs_out,
                }
            )

        return {
            "running": bool(self.config.get("running", False)),
            "active_season": self.config.get("active_season", "All"),
            "seasons": ["All"] + sorted(seasons),
            "devices": devices_out,
            "activity_log": self.activity_log[:20],
        }
