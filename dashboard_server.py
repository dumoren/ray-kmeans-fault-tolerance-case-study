from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path

from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from fastapi.staticfiles import StaticFiles
import uvicorn

from ray_kmeans.dashboard_service import DashboardService, RUN_TYPES


PROJECT_DIR = Path(__file__).resolve().parent
service = DashboardService(PROJECT_DIR)
app = FastAPI(title="Ray K-Means Control Center", version="1.0.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://127.0.0.1:5173", "http://localhost:5173"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/api/health")
def health() -> dict[str, object]:
    return {"ok": True, "name": "Ray K-Means Control Center"}


@app.get("/api/cluster")
def cluster() -> dict[str, object]:
    return service.cluster()


@app.get("/api/presets")
def presets() -> dict[str, dict[str, object]]:
    return service.presets()


@app.get("/api/runs")
def runs() -> dict[str, object]:
    return {"active": service.current(), "history": service.history()}


@app.get("/api/runs/{run_id}")
def run_detail(run_id: str) -> dict[str, object]:
    run = service.get_run(run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="Run not found")
    return run


@app.post("/api/experiments/{run_type}")
async def start_experiment(run_type: str, request: Request) -> dict[str, object]:
    if run_type not in RUN_TYPES:
        raise HTTPException(status_code=404, detail="Unknown experiment")
    try:
        body = await request.json()
    except Exception:
        body = {}
    try:
        return service.start_run(run_type, body.get("settings") if isinstance(body, dict) else None)
    except ValueError as error:
        raise HTTPException(status_code=422, detail=str(error)) from error
    except RuntimeError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error


@app.post("/api/runs/{run_id}/abort")
def abort_run(run_id: str) -> dict[str, object]:
    try:
        return service.abort(run_id)
    except KeyError as error:
        raise HTTPException(status_code=404, detail="Run not found") from error


@app.get("/api/runs/{run_id}/events")
async def stream_events(run_id: str, request: Request) -> StreamingResponse:
    if service.get_run(run_id) is None:
        raise HTTPException(status_code=404, detail="Run not found")

    async def generate():
        sequence = int(request.headers.get("last-event-id", "0") or 0)
        idle_ticks = 0
        while not await request.is_disconnected():
            events, done = service.events_after(run_id, sequence)
            if events:
                idle_ticks = 0
                for event in events:
                    sequence = int(event["sequence"])
                    yield f"id: {sequence}\nevent: {event['type']}\ndata: {json.dumps(event)}\n\n"
            else:
                idle_ticks += 1
                if idle_ticks % 15 == 0:
                    yield ": keep-alive\n\n"
            if done and not events:
                break
            await asyncio.sleep(0.5)

    return StreamingResponse(generate(), media_type="text/event-stream")


DIST_DIR = PROJECT_DIR / "dashboard" / "dist"
if DIST_DIR.exists():
    app.mount("/", StaticFiles(directory=DIST_DIR, html=True), name="dashboard")


def main() -> None:
    parser = argparse.ArgumentParser(description="Serve the Ray K-Means Control Center.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8088)
    parser.add_argument("--reload", action="store_true")
    args = parser.parse_args()
    uvicorn.run("dashboard_server:app", host=args.host, port=args.port, reload=args.reload)


if __name__ == "__main__":
    main()

