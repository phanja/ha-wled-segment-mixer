"""Async WLED JSON API client with safe single-segment patching and palette swatch resolution."""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
from typing import Any

import httpx

_http_client: httpx.AsyncClient | None = None


def _get_client(timeout: float = 6.0) -> httpx.AsyncClient:
    """Return a shared keep-alive httpx client to avoid per-tick TCP handshakes."""
    global _http_client
    if _http_client is None or _http_client.is_closed:
        _http_client = httpx.AsyncClient(
            timeout=timeout,
            limits=httpx.Limits(max_keepalive_connections=10, max_connections=20),
        )
    return _http_client


async def close_http_client() -> None:
    """Close the shared httpx client on app shutdown."""
    global _http_client
    if _http_client is not None and not _http_client.is_closed:
        await _http_client.aclose()
    _http_client = None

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

# Representative spectrum stops for Random Cycle (pal 1) and rainbow/dynamic effects.
DYNAMIC_SPECTRUM: list[list[int]] = [
    [255, 59, 48],
    [255, 160, 0],
    [255, 224, 0],
    [52, 210, 89],
    [0, 168, 255],
    [175, 82, 222],
]

_DYNAMIC_EFFECT_KEYWORDS = (
    "rainbow",
    "colorloop",
    "random colors",
    "colorful",
    "pride",
    "party",
    "plasma",
    "palette",
    "colorwaves",
    "bpm",
    "twinklefox",
    "twinklecat",
    "aurora",
    "pacifica",
    "swirl",
)

_SEASON_PATTERNS: list[tuple[str, re.Pattern[str]]] = [
    ("Xmas", re.compile(r"^(xmas|christmas|x-?mas)\b|^xmas\d+", re.IGNORECASE)),
    ("Halloween", re.compile(r"^(halloween|spooky)\b|^h\d+$", re.IGNORECASE)),
    ("Fall", re.compile(r"^(fall|thanksgiving|autumn)\b|^f\d+$", re.IGNORECASE)),
]


def is_dynamic_color_effect(fx_name: str) -> bool:
    name = (fx_name or "").lower()
    return any(kw in name for kw in _DYNAMIC_EFFECT_KEYWORDS)


def _is_non_black(rgb: Any) -> bool:
    if not isinstance(rgb, (list, tuple)) or len(rgb) < 3:
        return False
    return int(rgb[0]) > 0 or int(rgb[1]) > 0 or int(rgb[2]) > 0


def _rgb_list(rgb: Any) -> list[int]:
    if not isinstance(rgb, (list, tuple)) or len(rgb) < 3:
        return [0, 0, 0]
    return [max(0, min(255, int(rgb[0]))), max(0, min(255, int(rgb[1]))), max(0, min(255, int(rgb[2])))]


def _color_dist(a: list[int], b: list[int]) -> int:
    return abs(a[0] - b[0]) + abs(a[1] - b[1]) + abs(a[2] - b[2])


def _sample_palx_stops(stops: list[Any], max_dots: int = 6) -> list[list[int]]:
    """Extract distinct visible RGB stops from WLED /json/palx entries."""
    rgbs: list[list[int]] = []
    for entry in stops:
        if isinstance(entry, (list, tuple)) and len(entry) >= 4:
            rgb = _rgb_list(entry[1:4])
            if _is_non_black(rgb):
                rgbs.append(rgb)
    if not rgbs:
        return []

    # Collapse near-identical consecutive/repeated stops while preserving distinct hues
    distinct: list[list[int]] = []
    for rgb in rgbs:
        if all(_color_dist(rgb, existing) >= 45 for existing in distinct):
            distinct.append(rgb)
    if not distinct:
        distinct = [rgbs[0]]
    if len(distinct) <= max_dots:
        return distinct

    # Evenly sample across the palette stops
    out: list[list[int]] = []
    last_idx = len(distinct) - 1
    for i in range(max_dots):
        idx = round(i * last_idx / (max_dots - 1))
        out.append(distinct[idx])
    return out


def resolve_swatch_colors(
    pal_id: int,
    fx_name: str,
    col: list[Any] | None,
    palx: dict[str, Any] | None = None,
    max_palette_dots: int = 6,
) -> list[list[int]]:
    """Resolve accurate RGB swatch dots for a WLED segment or preset look.

    Matches wlights logic:
    - pal >= 6: use live /json/palx RGB stops (up to max_palette_dots distinct colors)
    - pal == 1 (Random Cycle): rainbow spectrum stops
    - pal in {2..5}: resolve c1/c2/c3 slots from segment col (up to 3 non-black colors)
    - pal == 0 (Default): non-black segment col slots (up to 3), else spectrum for dynamic effects
    """
    raw_cols = [_rgb_list(c) for c in (col or [])[:3]]
    non_black_cols = [c for c in raw_cols if _is_non_black(c)]

    if pal_id >= 6 and palx:
        entry = palx.get(str(pal_id))
        if isinstance(entry, list):
            if any(isinstance(x, str) and x == "r" for x in entry):
                return list(DYNAMIC_SPECTRUM)
            sampled = _sample_palx_stops(entry, max_dots=max_palette_dots)
            if sampled:
                return sampled

    if pal_id == 1:
        return list(DYNAMIC_SPECTRUM)

    if pal_id in (2, 3, 4, 5):
        if palx and isinstance(palx.get(str(pal_id)), list):
            ordered: list[list[int]] = []
            seen: set[str] = set()
            for token in palx[str(pal_id)]:
                if token in ("c1", "c2", "c3"):
                    idx = int(token[1]) - 1
                    if idx < len(raw_cols) and _is_non_black(raw_cols[idx]):
                        sig = f"{raw_cols[idx]}"
                        if sig not in seen:
                            ordered.append(raw_cols[idx])
                            seen.add(sig)
            if ordered:
                return ordered[:3]
        if non_black_cols:
            return non_black_cols[:3]
        return list(DYNAMIC_SPECTRUM) if is_dynamic_color_effect(fx_name) else []

    if pal_id == 0 and non_black_cols:
        return non_black_cols[:3]

    if is_dynamic_color_effect(fx_name):
        return list(DYNAMIC_SPECTRUM)

    if non_black_cols:
        return non_black_cols[:3]
    return []


def _hue_family(rgb: list[int]) -> str:
    """Map an RGB triple to a coarse color family name."""
    r, g, b = rgb[0], rgb[1], rgb[2]
    mx = max(r, g, b)
    mn = min(r, g, b)
    if mx < 20:
        return "off"
    if mx - mn < 32:
        return "white"
    d = float(mx - mn)
    if mx == r:
        hue = ((g - b) / d) % 6.0
    elif mx == g:
        hue = (b - r) / d + 2.0
    else:
        hue = (r - g) / d + 4.0
    deg = hue * 60.0
    if deg < 18 or deg >= 340:
        return "red"
    if deg < 42:
        return "orange"
    if deg < 72:
        return "gold"
    if deg < 165:
        return "green"
    if deg < 205:
        return "cyan"
    if deg < 260:
        return "blue"
    if deg < 305:
        return "purple"
    return "pink"


def classify_color_family(
    pal_id: int,
    pal_name: str,
    swatches: list[list[int]] | None,
) -> dict[str, Any]:
    """Return {'family': str, 'is_solid': bool} for neighbor color-conflict checks."""
    name = (pal_name or "").lower()
    if "c9" in name:
        return {"family": "c9", "is_solid": False}
    if "rainbow" in name or pal_id == 1:
        return {"family": "rainbow", "is_solid": False}
    colors = [c for c in (swatches or []) if _is_non_black(c)]
    if not colors:
        return {"family": "none", "is_solid": False}
    fams = [_hue_family(c) for c in colors]
    # Single color or all swatches share one dominant hue family -> treat as solid family
    unique = set(fams)
    if len(unique) == 1:
        return {"family": fams[0], "is_solid": True}
    # Check if majority of stops share one family (e.g. Forest = all green, Red Tide = all red)
    counts: dict[str, int] = {}
    for f in fams:
        counts[f] = counts.get(f, 0) + 1
    top_fam, top_n = max(counts.items(), key=lambda kv: kv[1])
    if top_n / len(fams) >= 0.75:
        return {"family": top_fam, "is_solid": True}
    return {"family": f"multi:{'-'.join(sorted(unique)[:3])}", "is_solid": False}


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


async def _fetch_palx(client: httpx.AsyncClient, base: str) -> dict[str, Any]:
    """Fetch all pages of WLED /json/palx so palette swatches match exact live colors."""
    try:
        r0 = await client.get(f"{base}/json/palx?page=0")
        r0.raise_for_status()
        d0 = r0.json()
        palx: dict[str, Any] = dict(d0.get("p", {}))
        max_page = min(20, int(d0.get("m", 0)))
        if max_page >= 1:
            pages = await asyncio.gather(
                *[client.get(f"{base}/json/palx?page={pg}") for pg in range(1, max_page + 1)],
                return_exceptions=True,
            )
            for resp in pages:
                if isinstance(resp, Exception):
                    continue
                try:
                    resp.raise_for_status()
                    palx.update(resp.json().get("p", {}))
                except Exception:
                    continue
        return palx
    except Exception:
        return {}


async def fetch_device_snapshot(ip: str, timeout: float = 6.0) -> dict[str, Any]:
    """Fetch info, live state, effects, palettes, palx colors, and presets from WLED."""
    base = _base_url(ip)
    client = _get_client(timeout)
    info_r, state_r, eff_r, pal_r, presets_r, palx = await asyncio.gather(
        client.get(f"{base}/json/info", timeout=timeout),
        client.get(f"{base}/json/state", timeout=timeout),
        client.get(f"{base}/json/eff", timeout=timeout),
        client.get(f"{base}/json/pal", timeout=timeout),
        client.get(f"{base}/presets.json", timeout=max(timeout, 10.0)),
        _fetch_palx(client, base),
    )
    for r in (info_r, state_r, eff_r, pal_r, presets_r):
        r.raise_for_status()
    state = state_r.json()
    if not state.get("seg"):
        await asyncio.sleep(0.35)
        state_r = await client.get(f"{base}/json/state", timeout=timeout)
        state_r.raise_for_status()
        state = state_r.json()

    info = info_r.json()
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
            fx_name = effects[fx_id] if 0 <= fx_id < len(effects) else f"FX {fx_id}"
            pal_name = palettes[pal_id] if 0 <= pal_id < len(palettes) else f"Pal {pal_id}"
            col = seg.get("col", [[255, 255, 255], [0, 0, 0], [0, 0, 0]])
            raw_fields = {k: seg[k] for k in SAFE_SEGMENT_KEYS if k in seg}
            segs[sid] = {
                "id": int(seg["id"]),
                "name": str(seg.get("n") or f"Segment {sid}"),
                "on": bool(seg.get("on", True)),
                "bri": int(seg.get("bri", 255)),
                "rev": bool(seg.get("rev", False)),
                "fx": fx_id,
                "fx_name": fx_name,
                "pal": pal_id,
                "pal_name": pal_name,
                "sx": int(seg.get("sx", 128)),
                "ix": int(seg.get("ix", 128)),
                "col": col,
                "swatches": resolve_swatch_colors(pal_id, fx_name, col, palx),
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
        fx_name = effects[fx_id] if 0 <= fx_id < len(effects) else f"FX {fx_id}"
        pal_name = palettes[pal_id] if 0 <= pal_id < len(palettes) else f"Pal {pal_id}"
        col = seg.get("col", [[0, 0, 0], [0, 0, 0], [0, 0, 0]])
        live_segments.append(
            {
                "id": int(seg["id"]),
                "name": str(seg.get("n") or f"Segment {seg['id']}"),
                "start": int(seg.get("start", 0)),
                "stop": int(seg.get("stop", 0)),
                "len": int(seg.get("len", 0)),
                "on": bool(seg.get("on", False)),
                "bri": int(seg.get("bri", 255)),
                "rev": bool(seg.get("rev", False)),
                "fx": fx_id,
                "fx_name": fx_name,
                "pal": pal_id,
                "pal_name": pal_name,
                "sx": int(seg.get("sx", 128)),
                "ix": int(seg.get("ix", 128)),
                "col": col,
                "swatches": resolve_swatch_colors(pal_id, fx_name, col, palx),
            }
        )

    led_count = int(info.get("leds", {}).get("count", 0))
    if not live_segments and led_count > 0:
        raise ValueError(f"WLED {ip} /json/state returned 0 segments")

    palettes_out: list[dict[str, Any]] = []
    for pal_id, pal_name in enumerate(palettes):
        sw = resolve_swatch_colors(pal_id, "", [], palx) if pal_id >= 6 or pal_id == 1 else []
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

    return {
        "name": str(info.get("name") or ip),
        "version": str(info.get("ver") or "unknown"),
        "led_count": led_count,
        "on": bool(state.get("on", False)),
        "bri": int(state.get("bri", 255)),
        "ps": int(state.get("ps", -1)),
        "pl": int(state.get("pl", -1)),
        "live_segments": live_segments,
        "presets": parsed_presets,
        "effects": effects,
        "palettes": palettes,
        "palettes_out": palettes_out,
        "palx": palx,
    }


def build_segment_patch(
    target_segment_id: int,
    preset_segment: dict[str, Any],
    keep_brightness: bool = True,
    keep_reverse: bool = False,
    turn_on: bool = True,
) -> dict[str, Any]:
    """Build a minimal JSON segment patch targeting only target_segment_id."""
    raw = preset_segment.get("raw", {})
    patch: dict[str, Any] = {"id": int(target_segment_id)}
    for key in SAFE_SEGMENT_KEYS:
        if key == "rev" and keep_reverse:
            continue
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
    client = _get_client(timeout)
    r = await client.post(f"{base}/json/state", json=payload, timeout=timeout)
    r.raise_for_status()
    return r.json()


async def post_segment_reverse(
    ip: str,
    seg_id: int,
    rev: bool,
    timeout: float = 6.0,
) -> dict[str, Any]:
    """Toggle reverse direction on a single segment without affecting others."""
    base = _base_url(ip)
    payload = {"seg": [{"id": int(seg_id), "rev": bool(rev)}]}
    client = _get_client(timeout)
    r = await client.post(f"{base}/json/state", json=payload, timeout=timeout)
    r.raise_for_status()
    return r.json()


async def post_power(ip: str, on: bool, off_preset_id: int | None = None, timeout: float = 6.0) -> dict[str, Any]:
    """Turn a WLED controller on or off cleanly."""
    base = _base_url(ip)
    payload: dict[str, Any] = {"ps": int(off_preset_id)} if (not on and off_preset_id) else {"on": bool(on)}
    client = _get_client(timeout)
    r = await client.post(f"{base}/json/state", json=payload, timeout=timeout)
    r.raise_for_status()
    return r.json()
