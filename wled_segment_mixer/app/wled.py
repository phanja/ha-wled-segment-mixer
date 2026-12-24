"""Async WLED JSON API client with safe single-segment patching."""

from __future__ import annotations

import hashlib
import json
import re
from typing import Any

import httpx

# Only effect/appearance fields — never start/stop/len/sel/mainseg so other
# segments and segment bounds are never touched.
SAFE_SEGMENT_KEYS = (
    "fx",
    "sx",
    "ix",
    "pal",
    "col",
    "c1",
    "c2",
    "c3",
    "mi",
    "rev",
    "o1",
    "o2",
    "o3",
    "si",
    "m12",
    "cct",
)

_SEASON_PATTERNS: list[tuple[str, re.Pattern[str]]] = [
    ("Xmas", re.compile(r"^(xmas|christmas|x-?mas)\b|^xmas\d+", re.IGNORECASE)),
    ("Halloween", re.compile(r"^(halloween|spooky)\b|^h\d+$", re.IGNORECASE)),
    ("Fall", re.compile(r"^(fall|thanksgiving|autumn)\b|^f\d+$", re.IGNORECASE)),
]


def effect_signature(raw: dict[str, Any]) -> str:
    """Compute a deterministic hash for a segment's effect/appearance settings."""
    canonical = {k: raw[k] for k in SAFE_SEGMENT_KEYS if k in raw}
    blob = json.dumps(canonical, sort_keys=True, separators=(",", ":"))
    return hashlib.sha1(blob.encode("utf-8")).hexdigest()[:10]


def classify_season(preset_name: str) -> str:
    """Infer a season bucket from a WLED preset name."""
    name = (preset_name or "").strip()
    if not name:
        return "Other"
    if name.lower() in {"off", "solid - off", "all off"}:
        return "System"
    for season, pat in _SEASON_PATTERNS:
        if pat.search(name):
            return season
    return "Other"


def _base_url(ip: str) -> str:
    clean = ip.strip().rstrip("/")
    if clean.startswith("http://") or clean.startswith("https://"):
        return clean
    return f"http://{clean}"


async def fetch_device_snapshot(ip: str, timeout: float = 6.0) -> dict[str, Any]:
    """Fetch info, live state, effects, palettes, and presets from a WLED controller."""
    base = _base_url(ip)
    async with httpx.AsyncClient(timeout=timeout) as client:
        info_r = await client.get(f"{base}/json/info")
        info_r.raise_for_status()
        state_r = await client.get(f"{base}/json/state")
        state_r.raise_for_status()
        eff_r = await client.get(f"{base}/json/eff")
        eff_r.raise_for_status()
        pal_r = await client.get(f"{base}/json/pal")
        pal_r.raise_for_status()
        presets_r = await client.get(f"{base}/presets.json")
        presets_r.raise_for_status()

    info = info_r.json()
    state = state_r.json()
    effects: list[str] = eff_r.json()
    palettes: list[str] = pal_r.json()
    raw_presets: dict[str, Any] = presets_r.json()

    parsed_presets: dict[str, dict[str, Any]] = {}
    for pid, body in sorted(
        raw_presets.items(), key=lambda kv: int(kv[0]) if kv[0].isdigit() else 99999
    ):
        if pid == "0" or not isinstance(body, dict):
            continue
        name = str(body.get("n") or f"Preset {pid}").strip()
        if "playlist" in body:
            continue
        season = classify_season(name)
        segs: dict[str, dict[str, Any]] = {}
        for seg in body.get("seg", []):
            if not isinstance(seg, dict):
                continue
            if seg.get("stop") == 0 and "id" not in seg:
                continue
            if "id" not in seg:
                continue
            sid = str(seg["id"])
            fx_id = int(seg.get("fx", 0))
            pal_id = int(seg.get("pal", 0))
            raw_fields = {k: seg[k] for k in SAFE_SEGMENT_KEYS if k in seg}
            segs[sid] = {
                "id": int(seg["id"]),
                "name": str(seg.get("n") or f"Segment {sid}"),
                "on": bool(seg.get("on", True)),
                "bri": int(seg.get("bri", 255)),
                "fx": fx_id,
                "fx_name": effects[fx_id] if 0 <= fx_id < len(effects) else f"FX {fx_id}",
                "pal": pal_id,
                "pal_name": palettes[pal_id] if 0 <= pal_id < len(palettes) else f"Pal {pal_id}",
                "sx": int(seg.get("sx", 128)),
                "ix": int(seg.get("ix", 128)),
                "col": seg.get("col", [[255, 255, 255], [0, 0, 0], [0, 0, 0]]),
                "raw": raw_fields,
                "sig": effect_signature(raw_fields),
            }
        parsed_presets[pid] = {
            "id": pid,
            "name": name,
            "season": season,
            "segments": segs,
        }

    live_segments: list[dict[str, Any]] = []
    for seg in state.get("seg", []):
        if not isinstance(seg, dict) or "id" not in seg:
            continue
        fx_id = int(seg.get("fx", 0))
        pal_id = int(seg.get("pal", 0))
        live_segments.append(
            {
                "id": int(seg["id"]),
                "name": str(seg.get("n") or f"Segment {seg['id']}"),
                "start": int(seg.get("start", 0)),
                "stop": int(seg.get("stop", 0)),
                "len": int(seg.get("len", 0)),
                "on": bool(seg.get("on", False)),
                "bri": int(seg.get("bri", 255)),
                "fx": fx_id,
                "fx_name": effects[fx_id] if 0 <= fx_id < len(effects) else f"FX {fx_id}",
                "pal": pal_id,
                "pal_name": palettes[pal_id] if 0 <= pal_id < len(palettes) else f"Pal {pal_id}",
                "sx": int(seg.get("sx", 128)),
                "ix": int(seg.get("ix", 128)),
                "col": seg.get("col", [[0, 0, 0], [0, 0, 0], [0, 0, 0]]),
            }
        )

    return {
        "name": str(info.get("name") or ip),
        "version": str(info.get("ver") or "unknown"),
        "led_count": int(info.get("leds", {}).get("count", 0)),
        "on": bool(state.get("on", False)),
        "bri": int(state.get("bri", 255)),
        "ps": int(state.get("ps", -1)),
        "pl": int(state.get("pl", -1)),
        "live_segments": live_segments,
        "presets": parsed_presets,
        "effects": effects,
        "palettes": palettes,
    }


def build_segment_patch(
    target_segment_id: int,
    preset_segment: dict[str, Any],
    keep_brightness: bool = True,
    turn_on: bool = True,
) -> dict[str, Any]:
    """Build a minimal JSON segment patch targeting only target_segment_id."""
    raw = preset_segment.get("raw", {})
    patch: dict[str, Any] = {"id": int(target_segment_id)}
    for key in SAFE_SEGMENT_KEYS:
        if key in raw:
            patch[key] = raw[key]
    if turn_on:
        patch["on"] = True
    if not keep_brightness and "bri" in preset_segment:
        patch["bri"] = int(preset_segment["bri"])
    return patch


async def post_segment_patch(
    ip: str,
    segment_patch: dict[str, Any],
    transition_ds: int = 7,
    ensure_power_on: bool = False,
    timeout: float = 6.0,
) -> dict[str, Any]:
    """Send an atomic single-segment update to WLED /json/state."""
    base = _base_url(ip)
    payload: dict[str, Any] = {
        "transition": max(0, min(255, int(transition_ds))),
        "seg": [segment_patch],
    }
    if ensure_power_on:
        payload["on"] = True
    async with httpx.AsyncClient(timeout=timeout) as client:
        r = await client.post(f"{base}/json/state", json=payload)
        r.raise_for_status()
        return r.json()


async def post_power(ip: str, on: bool, off_preset_id: int | None = None, timeout: float = 6.0) -> dict[str, Any]:
    """Turn a WLED controller on or off cleanly."""
    base = _base_url(ip)
    payload: dict[str, Any] = {"ps": int(off_preset_id)} if (not on and off_preset_id) else {"on": bool(on)}
    async with httpx.AsyncClient(timeout=timeout) as client:
        r = await client.post(f"{base}/json/state", json=payload)
        r.raise_for_status()
        return r.json()
