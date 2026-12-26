"""FastAPI backend for the WLED Segment Mixer Home Assistant App."""

from __future__ import annotations

import asyncio
import json
import sys
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from app.mixer import MixerEngine
from app.wled import close_http_client

STATIC_DIR = Path(__file__).parent / "static"
engine = MixerEngine()


async def _stdin_listener() -> None:
    """Listen for JSON commands sent via Home Assistant's hassio.app_stdin service."""
    loop = asyncio.get_running_loop()
    while True:
        line = await loop.run_in_executor(None, sys.stdin.readline)
        if not line:
            await asyncio.sleep(1.0)
            continue
        raw = line.strip()
        if not raw:
            continue
        try:
            cmd = json.loads(raw) if raw.startswith("{") else {"action": raw.lower()}
        except Exception as exc:
            print(f"[stdin] Invalid command '{raw}': {exc}", flush=True)
            continue

        action = str(cmd.get("action") or "").lower()
        try:
            if action in ("start", "resume", "on"):
                await engine.start(
                    season=cmd.get("season"),
                    step_immediately=bool(cmd.get("step_immediately", True)),
                )
            elif action in ("stop", "off"):
                await engine.stop(turn_off=bool(cmd.get("turn_off", False)))
            elif action == "pause":
                await engine.stop(turn_off=False)
            elif action == "shuffle":
                await engine.shuffle_all()
            elif action == "sync":
                await engine.sync_all()
            elif action == "season" and cmd.get("season"):
                engine.set_season(str(cmd["season"]))
            elif action == "apply":
                await engine.apply_preset_to_segment(
                    device_id=str(cmd["device_id"]),
                    seg_id=int(cmd["segment_id"]),
                    preset_ref=str(cmd["preset"]),
                    source_segment_id=cmd.get("source_segment_id"),
                    keep_brightness=cmd.get("keep_brightness"),
                    transition_ds=cmd.get("transition_ds"),
                )
        except Exception as exc:
            print(f"[stdin] Command '{action}' failed: {exc}", flush=True)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    await engine.start_background_loop()
    sync_task = asyncio.create_task(engine.sync_all())
    stdin_task = asyncio.create_task(_stdin_listener())
    try:
        yield
    finally:
        stdin_task.cancel()
        sync_task.cancel()
        await engine.stop_background_loop()
        await close_http_client()


app = FastAPI(title="WLED Segment Mixer", lifespan=lifespan)
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


class DeviceRequest(BaseModel):
    id: str | None = None
    name: str = Field(..., min_length=1)
    ip: str = Field(..., min_length=4)
    enabled: bool = True


class SeasonRequest(BaseModel):
    season: str = Field(..., min_length=1)


class StartRequest(BaseModel):
    season: str | None = None
    step_immediately: bool = True


class StopRequest(BaseModel):
    turn_off: bool = False


class SegmentUpdateRequest(BaseModel):
    enabled: bool | None = None
    locked: bool | None = None
    mode: str | None = None
    min_seconds: int | None = None
    max_seconds: int | None = None
    transition_ds: int | None = None
    keep_brightness: bool | None = None
    keep_reverse: bool | None = None
    dedupe: bool | None = None
    use_saved_looks: bool | None = None
    avoid_neighbor_colors: bool | None = None
    neighbors: list[str] | None = None
    palette_pool: list[dict[str, Any]] | None = None
    presets: list[str] | None = None
    source_segment_id: int | None = None


class CaptureLooksRequest(BaseModel):
    season: str | None = None
    include_off: bool = False
    switch_to_saved: bool = True


class UpdateLookRequest(BaseModel):
    name: str | None = None
    enabled: bool | None = None
    season: str | None = None
    pal: int | None = None
    col: list[list[int]] | None = None
    rev: bool | None = None
    sx: int | None = None
    ix: int | None = None
    color_pool: list[dict[str, Any]] | None = None


class PresetColorRuleRequest(BaseModel):
    sig: str = Field(..., min_length=1)
    color_pool: list[dict[str, Any]] = Field(default_factory=list)


class DuplicateLookRequest(BaseModel):
    name: str | None = None


class SendLookRequest(BaseModel):
    dst_device_id: str = Field(..., min_length=1)
    dst_seg_id: int
    apply_now: bool = False
    name: str | None = None
    season: str | None = None
    pal: int | None = None
    col: list[list[int]] | None = None
    rev: bool | None = None
    sx: int | None = None
    ix: int | None = None
    color_pool: list[dict[str, Any]] | None = None


class SoloRequest(BaseModel):
    step_immediately: bool = True


class ReverseRequest(BaseModel):
    rev: bool


class ApplyPresetRequest(BaseModel):
    preset: str = Field(..., min_length=1)
    source_segment_id: int | None = None
    keep_brightness: bool | None = None
    transition_ds: int | None = None


@app.get("/")
async def index():
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/api/status")
async def get_status():
    return engine.get_status()


@app.post("/api/sync")
async def sync_all():
    return await engine.sync_all()


@app.post("/api/devices/{device_id}/sync")
async def sync_device(device_id: str):
    try:
        await engine.sync_device(device_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=502, detail=str(exc))
    return engine.get_status()


@app.post("/api/devices")
async def add_device(req: DeviceRequest):
    dev = engine.add_or_update_device(name=req.name, ip=req.ip, device_id=req.id, enabled=req.enabled)
    try:
        await engine.sync_device(dev["id"])
    except Exception:
        pass
    return engine.get_status()


@app.delete("/api/devices/{device_id}")
async def remove_device(device_id: str):
    engine.remove_device(device_id)
    return engine.get_status()


@app.post("/api/season")
async def set_season(req: SeasonRequest):
    engine.set_season(req.season)
    return engine.get_status()


@app.post("/api/start")
async def start_mixer(req: StartRequest | None = None):
    body = req or StartRequest()
    await engine.start(season=body.season, step_immediately=body.step_immediately)
    return engine.get_status()


@app.post("/api/stop")
async def stop_mixer(req: StopRequest | None = None):
    body = req or StopRequest()
    await engine.stop(turn_off=body.turn_off)
    return engine.get_status()


@app.post("/api/shuffle")
async def shuffle_all():
    results = await engine.shuffle_all()
    return {"applied": results, "status": engine.get_status()}


@app.put("/api/segments/{device_id}/{seg_id}")
async def update_segment(device_id: str, seg_id: int, req: SegmentUpdateRequest):
    updates = req.model_dump(exclude_none=True)
    # Allow explicit null clearing of source_segment_id via raw field check
    if "source_segment_id" in req.model_fields_set and req.source_segment_id is None:
        updates["source_segment_id"] = None
    engine.update_segment_config(device_id, seg_id, updates)
    return engine.get_status()


@app.post("/api/segments/{device_id}/{seg_id}/apply")
async def apply_segment_preset(device_id: str, seg_id: int, req: ApplyPresetRequest):
    try:
        result = await engine.apply_preset_to_segment(
            device_id=device_id,
            seg_id=seg_id,
            preset_ref=req.preset,
            source_segment_id=req.source_segment_id,
            keep_brightness=req.keep_brightness,
            transition_ds=req.transition_ds,
            auto_color_pool=True,
        )
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=502, detail=str(exc))
    return {"result": result, "status": engine.get_status()}


@app.post("/api/segments/{device_id}/{seg_id}/next")
async def step_segment(device_id: str, seg_id: int):
    try:
        result = await engine.step_segment(device_id, seg_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=502, detail=str(exc))
    if result is None:
        raise HTTPException(status_code=400, detail="No matching presets or looks for this segment/season.")
    return {"result": result, "status": engine.get_status()}


@app.post("/api/segments/{device_id}/{seg_id}/solo")
async def solo_segment(device_id: str, seg_id: int, req: SoloRequest | None = None):
    body = req or SoloRequest()
    await engine.solo_segment(device_id, seg_id, step_immediately=body.step_immediately)
    return engine.get_status()


@app.post("/api/segments/{device_id}/{seg_id}/reverse")
async def set_segment_reverse(device_id: str, seg_id: int, req: ReverseRequest):
    try:
        result = await engine.set_segment_reverse(device_id, seg_id, req.rev)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=502, detail=str(exc))
    return {"result": result, "status": engine.get_status()}


@app.post("/api/segments/{device_id}/{seg_id}/looks/capture")
async def capture_looks(device_id: str, seg_id: int, req: CaptureLooksRequest | None = None):
    body = req or CaptureLooksRequest()
    try:
        result = engine.capture_looks(
            device_id=device_id,
            seg_id=seg_id,
            season=body.season,
            include_off=body.include_off,
            switch_to_saved=body.switch_to_saved,
        )
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    return {"result": result, "status": engine.get_status()}


@app.put("/api/segments/{device_id}/{seg_id}/looks/{look_id}")
async def update_look(device_id: str, seg_id: int, look_id: str, req: UpdateLookRequest):
    try:
        engine.update_look(device_id, seg_id, look_id, req.model_dump(exclude_none=True))
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    return engine.get_status()


@app.delete("/api/segments/{device_id}/{seg_id}/looks/{look_id}")
async def delete_look(device_id: str, seg_id: int, look_id: str):
    engine.delete_look(device_id, seg_id, look_id)
    return engine.get_status()


@app.post("/api/segments/{device_id}/{seg_id}/looks/{look_id}/apply")
async def apply_look(device_id: str, seg_id: int, look_id: str):
    try:
        result = await engine.apply_saved_look(device_id, seg_id, look_id, auto_color_pool=True)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=502, detail=str(exc))
    return {"result": result, "status": engine.get_status()}


@app.post("/api/segments/{device_id}/{seg_id}/looks/{look_id}/duplicate")
async def duplicate_look(device_id: str, seg_id: int, look_id: str, req: DuplicateLookRequest | None = None):
    body = req or DuplicateLookRequest()
    try:
        engine.duplicate_look(device_id, seg_id, look_id, new_name=body.name)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    return engine.get_status()


@app.post("/api/segments/{device_id}/{seg_id}/looks/{look_id}/send")
async def send_look_to_segment(device_id: str, seg_id: int, look_id: str, req: SendLookRequest):
    overrides = req.model_dump(exclude={"dst_device_id", "dst_seg_id", "apply_now"}, exclude_none=True)
    try:
        result = await engine.copy_look_to_segment(
            src_device_id=device_id,
            src_seg_id=seg_id,
            look_id=look_id,
            dst_device_id=req.dst_device_id,
            dst_seg_id=req.dst_seg_id,
            overrides=overrides,
            apply_now=req.apply_now,
        )
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=502, detail=str(exc))
    return {"result": result, "status": engine.get_status()}


@app.post("/api/segments/{device_id}/{seg_id}/next-color")
async def step_segment_color(device_id: str, seg_id: int):
    try:
        result = await engine.step_color_only(device_id, seg_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=502, detail=str(exc))
    if result is None:
        raise HTTPException(status_code=400, detail="Add at least one palette/color to this segment's Color Pool first.")
    return {"result": result, "status": engine.get_status()}


@app.put("/api/segments/{device_id}/{seg_id}/preset-color-rule")
async def set_preset_color_rule(device_id: str, seg_id: int, req: PresetColorRuleRequest):
    engine.set_preset_color_rule(
        device_id=device_id,
        seg_id=seg_id,
        sig=req.sig,
        color_pool=req.color_pool,
    )
    return engine.get_status()
