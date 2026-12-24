"""Persistent config and independent per-segment WLED scheduler engine."""

from __future__ import annotations

import asyncio
import json
import os
import random
import re
import time
from pathlib import Path
from typing import Any

from app.wled import build_segment_patch, fetch_device_snapshot, post_power, post_segment_patch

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
    }


class MixerEngine:
    """Manages WLED controller snapshots, config persistence, and per-segment timers."""

    def __init__(self) -> None:
        self.config: dict[str, Any] = self._load_config()
        self.snapshots: dict[str, dict[str, Any]] = {}
        self.errors: dict[str, str] = {}
        self.last_sync: dict[str, float] = {}
        self.device_locks: dict[str, asyncio.Lock] = {}
        self.runtime: dict[str, dict[str, Any]] = {}
        self._loop_task: asyncio.Task[None] | None = None
        self._wake_event = asyncio.Event()
        self.activity_log: list[dict[str, Any]] = []

    def _load_config(self) -> dict[str, Any]:
        if CONFIG_PATH.is_file():
            try:
                cfg = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
                if isinstance(cfg, dict) and "devices" in cfg:
                    cfg.setdefault("active_season", "All")
                    cfg.setdefault("running", False)
                    cfg.setdefault("segments", {})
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
            cfg = {
                "enabled": bool(seg.get("on", False)),
                "locked": False,
                "mode": "shuffle",
                "min_seconds": 15,
                "max_seconds": 45,
                "transition_ds": 7,
                "keep_brightness": True,
                # Empty list means "auto: all presets in the active season where this segment is on"
                "presets": [],
                # Optional: pull looks from a different segment ID if desired
                "source_segment_id": None,
            }
            self.config["segments"][key] = cfg
        return cfg

    def get_candidate_presets(
        self, device_id: str, seg_id: int, season: str | None = None
    ) -> list[dict[str, Any]]:
        snap = self.snapshots.get(device_id)
        if not snap:
            return []
        key = self._seg_key(device_id, seg_id)
        seg_cfg = self.config["segments"].get(key, {})
        active_season = season or self.config.get("active_season", "All")
        selected_ids: list[str] = [str(x) for x in seg_cfg.get("presets", [])]
        source_sid = str(seg_cfg["source_segment_id"]) if seg_cfg.get("source_segment_id") is not None else str(seg_id)

        candidates: list[dict[str, Any]] = []
        for pid, preset in snap["presets"].items():
            if preset["season"] == "System":
                continue
            pseg = preset["segments"].get(source_sid)
            if not pseg:
                continue
            if selected_ids:
                if pid not in selected_ids and preset["name"] not in selected_ids:
                    continue
            else:
                if active_season != "All" and preset["season"] != active_season:
                    continue
                if not pseg.get("on", True):
                    continue
            candidates.append(preset)
        return candidates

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
                self.runtime.setdefault(
                    key,
                    {"last_preset_id": None, "last_preset_name": None, "next_change_at": None, "seq_index": 0},
                )
            if changed:
                self.save_config()
            self._log(f"Synced {dev['name']} ({dev['ip']}): {len(snap['live_segments'])} segments, {len(snap['presets'])} presets")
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

    def add_or_update_device(self, name: str, ip: str, device_id: str | None = None, enabled: bool = True) -> dict[str, Any]:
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
        for k in [k for k in self.config["segments"] if k.startswith(f"{device_id}:")]:
            self.config["segments"].pop(k, None)
        for k in [k for k in self.runtime if k.startswith(f"{device_id}:")]:
            self.runtime.pop(k, None)
        self.save_config()

    def update_segment_config(self, device_id: str, seg_id: int, updates: dict[str, Any]) -> dict[str, Any]:
        key = self._seg_key(device_id, seg_id)
        cfg = self.config["segments"].setdefault(
            key,
            {
                "enabled": False,
                "locked": False,
                "mode": "shuffle",
                "min_seconds": 15,
                "max_seconds": 45,
                "transition_ds": 7,
                "keep_brightness": True,
                "presets": [],
                "source_segment_id": None,
            },
        )
        allowed = {
            "enabled",
            "locked",
            "mode",
            "min_seconds",
            "max_seconds",
            "transition_ds",
            "keep_brightness",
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
            self._schedule_segment(device_id, seg_id, delay_seconds=self._pick_delay(cfg))
            self._wake_event.set()
        return cfg

    def _pick_delay(self, seg_cfg: dict[str, Any]) -> float:
        lo = float(seg_cfg.get("min_seconds", 15))
        hi = float(seg_cfg.get("max_seconds", 45))
        return random.uniform(lo, max(lo, hi))

    def _schedule_segment(self, device_id: str, seg_id: int, delay_seconds: float) -> None:
        key = self._seg_key(device_id, seg_id)
        rt = self.runtime.setdefault(
            key,
            {"last_preset_id": None, "last_preset_name": None, "next_change_at": None, "seq_index": 0},
        )
        rt["next_change_at"] = time.time() + delay_seconds

    async def apply_preset_to_segment(
        self,
        device_id: str,
        seg_id: int,
        preset_ref: str,
        source_segment_id: int | None = None,
        keep_brightness: bool | None = None,
        transition_ds: int | None = None,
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

        keep_bri = bool(seg_cfg.get("keep_brightness", True) if keep_brightness is None else keep_brightness)
        tr_ds = int(seg_cfg.get("transition_ds", 7) if transition_ds is None else transition_ds)
        patch = build_segment_patch(seg_id, pseg, keep_brightness=keep_bri, turn_on=True)

        async with self._get_lock(device_id):
            resp = await post_segment_patch(
                dev["ip"],
                patch,
                transition_ds=tr_ds,
                ensure_power_on=not snap.get("on", True),
            )

        # Update cached snapshot for UI responsiveness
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
                if not keep_bri:
                    live["bri"] = pseg["bri"]
                break
        snap["on"] = True
        snap["pl"] = -1

        rt = self.runtime.setdefault(
            key,
            {"last_preset_id": None, "last_preset_name": None, "next_change_at": None, "seq_index": 0},
        )
        rt["last_preset_id"] = preset["id"]
        rt["last_preset_name"] = preset["name"]
        seg_name = next((s["name"] for s in snap["live_segments"] if s["id"] == seg_id), f"Seg {seg_id}")
        self._log(f"{dev['name']} / {seg_name} -> {preset['name']} ({pseg['fx_name']})")
        return {"success": bool(resp.get("success", True)), "preset": preset["name"], "effect": pseg["fx_name"], "patch": patch}

    async def step_segment(self, device_id: str, seg_id: int) -> dict[str, Any] | None:
        key = self._seg_key(device_id, seg_id)
        seg_cfg = self.config["segments"].get(key, {})
        candidates = self.get_candidate_presets(device_id, seg_id)
        if not candidates:
            return None

        rt = self.runtime.setdefault(
            key,
            {"last_preset_id": None, "last_preset_name": None, "next_change_at": None, "seq_index": 0},
        )
        if seg_cfg.get("mode", "shuffle") == "sequential":
            idx = int(rt.get("seq_index", 0)) % len(candidates)
            choice = candidates[idx]
            rt["seq_index"] = (idx + 1) % len(candidates)
        else:
            last_id = rt.get("last_preset_id")
            pool = [p for p in candidates if p["id"] != last_id] if len(candidates) > 1 else candidates
            choice = random.choice(pool)

        result = await self.apply_preset_to_segment(device_id, seg_id, choice["id"])
        if self.config.get("running"):
            self._schedule_segment(device_id, seg_id, self._pick_delay(seg_cfg))
        return result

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
        if not self.snapshots:
            await self.sync_all()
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
                    self.runtime.setdefault(self._seg_key(dev["id"], seg["id"]), {})["next_change_at"] = now + delay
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
                snap = self.snapshots.get(dev["id"])
                if not snap:
                    continue
                for seg in snap["live_segments"]:
                    sid = seg["id"]
                    key = self._seg_key(dev["id"], sid)
                    cfg = self._ensure_segment_config(dev["id"], seg)
                    if not cfg.get("enabled") or cfg.get("locked"):
                        continue
                    rt = self.runtime.setdefault(
                        key,
                        {"last_preset_id": None, "last_preset_name": None, "next_change_at": None, "seq_index": 0},
                    )
                    due = rt.get("next_change_at")
                    if due is None:
                        due = now + self._pick_delay(cfg)
                        rt["next_change_at"] = due
                    if due <= now:
                        try:
                            await self.step_segment(dev["id"], sid)
                        except Exception as exc:
                            self._log(f"Timer step failed on {dev['name']} seg {sid}: {exc}", level="error")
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
                    rt = self.runtime.get(key, {})
                    candidates = self.get_candidate_presets(did, sid)
                    candidate_ids = {c["id"] for c in candidates}
                    pinned_ids = {str(x) for x in cfg.get("presets", [])}
                    src_sid = str(
                        cfg["source_segment_id"]
                        if cfg.get("source_segment_id") is not None
                        else sid
                    )
                    preset_looks: list[dict[str, Any]] = []
                    for pid, p in snap["presets"].items():
                        if p["season"] == "System":
                            continue
                        pseg = p["segments"].get(src_sid)
                        if not pseg:
                            continue
                        preset_looks.append(
                            {
                                "id": pid,
                                "name": p["name"],
                                "season": p["season"],
                                "on": bool(pseg.get("on", True)),
                                "bri": int(pseg.get("bri", 255)),
                                "fx": int(pseg.get("fx", 0)),
                                "fx_name": pseg.get("fx_name", ""),
                                "pal": int(pseg.get("pal", 0)),
                                "pal_name": pseg.get("pal_name", ""),
                                "sx": int(pseg.get("sx", 128)),
                                "ix": int(pseg.get("ix", 128)),
                                "col": pseg.get("col", [[0, 0, 0]]),
                                "pinned": pid in pinned_ids or p["name"] in pinned_ids,
                                "in_pool": pid in candidate_ids,
                                "is_last": rt.get("last_preset_id") == pid,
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
