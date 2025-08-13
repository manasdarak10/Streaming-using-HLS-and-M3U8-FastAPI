from fastapi import FastAPI, Request, Query
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
import subprocess
import os
import threading
import asyncio
import atexit
import psutil
import time
from datetime import datetime

app = FastAPI()

# Mount static folder for HLS segments
app.mount("/static", StaticFiles(directory="static"), name="static")
templates = Jinja2Templates(directory="templates")

# Camera configurations
CAMERA_INPUTS = {
    "cam1": {"type": "file", "path": "videos/video1.mp4"},
    "cam2": {"type": "file", "path": "videos/video2.mp4"},
    "cam3": {"type": "file", "path": "videos/video3.mp4"},
    "cam4": {"type": "webcam", "device": "video=HP Wide Vision HD Camera"},
    "cam5": {"type": "rtsp", "url": "rtsp://admin:Iam_ICICI1@172.16.10.138:554/cam/realmonitor?channel=1&subtype=0"}
}

# === Inactivity policy ===
IDLE_TIMEOUT = 10          # seconds with 0 viewers before stopping
HEARTBEAT_SWEEP = 2        # how often cleanup runs

# State tracker
ffmpeg_state = {
    cam: {
        "process": None,
        "status": "stopped",
        "pid": None,
        "started_at": None,
        "lock": asyncio.Lock()
    }
    for cam in CAMERA_INPUTS.keys()
}

STATIC_STREAM_BASE = os.path.join("static", "stream")

# Track active viewers
active_viewers = {cam: {} for cam in CAMERA_INPUTS.keys()}
idle_since = {cam: None for cam in CAMERA_INPUTS.keys()}


def _build_ffmpeg_cmd(cam, config, output_path):
    base_cmd = []
    if config["type"] == "file":
        base_cmd = ['ffmpeg', '-re', '-i', config["path"]]
    elif config["type"] == "webcam":
        base_cmd = ['ffmpeg', '-f', 'dshow', '-i', config["device"]]
    elif config["type"] == "rtsp":
        base_cmd = ['ffmpeg', '-rtsp_transport', 'tcp', '-i', config["url"]]
    else:
        return None

    # Force live playback (only latest segment, no caching)
    return base_cmd + [
        '-vcodec', 'libx264',
        '-preset', 'veryfast',
        '-tune', 'zerolatency',
        '-f', 'hls',
        '-hls_time', '1',
        '-hls_list_size', '1',
        '-hls_flags', 'delete_segments+append_list',
        '-hls_allow_cache', '0',
        output_path
    ]


def _ensure_output_dir(cam):
    outdir = os.path.join(STATIC_STREAM_BASE, cam)
    os.makedirs(outdir, exist_ok=True)
    return os.path.join(outdir, "index.m3u8")


def start_stream_background(cam, config):
    try:
        output_path = _ensure_output_dir(cam)
        ffmpeg_cmd = _build_ffmpeg_cmd(cam, config, output_path)
        if ffmpeg_cmd is None:
            ffmpeg_state[cam]["status"] = "error"
            return

        print(f"[INFO] Starting FFmpeg for {cam}: {' '.join(ffmpeg_cmd)}")

        process = subprocess.Popen(
            ffmpeg_cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            universal_newlines=True,
            bufsize=1
        )

        ffmpeg_state[cam].update({
            "process": process,
            "pid": process.pid,
            "status": "running",
            "started_at": time.time()
        })

        idle_since[cam] = None

        def log_ffmpeg():
            for line in process.stdout:
                print(f"[FFmpeg {cam}] {line.strip()}")

        threading.Thread(target=log_ffmpeg, daemon=True).start()

        process.wait()
        if ffmpeg_state[cam]["process"] is process:
            ffmpeg_state[cam].update({
                "status": "stopped",
                "pid": None,
                "process": None,
                "started_at": None
            })

    except Exception as e:
        print(f"[ERROR] {cam}: {e}")
        ffmpeg_state[cam]["status"] = "error"


def stop_stream_background(cam):
    deleted = 0
    try:
        state = ffmpeg_state.get(cam)
        if not state:
            return {"deleted": 0, "message": "unknown cam"}

        proc = state.get("process")
        if proc and proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()

        ffmpeg_state[cam].update({
            "process": None,
            "pid": None,
            "status": "stopped",
            "started_at": None
        })
        idle_since[cam] = None

        folder_path = os.path.join(STATIC_STREAM_BASE, cam)
        if os.path.exists(folder_path):
            for f in os.listdir(folder_path):
                if f.endswith(".ts") or f.endswith(".m3u8"):
                    os.remove(os.path.join(folder_path, f))
                    deleted += 1

        return {"deleted": deleted, "message": "stopped"}
    except Exception as e:
        return {"deleted": deleted, "message": str(e)}


@app.get("/", response_class=HTMLResponse)
async def index(request: Request):
    return templates.TemplateResponse("index.html", {"request": request})


@app.get("/start_stream")
async def start_stream(cam: str = Query("cam1"), viewer_id: str | None = Query(default=None)):
    config = CAMERA_INPUTS.get(cam)
    if not config:
        return JSONResponse(content={"message": f"No config for {cam}"}, status_code=404)

    if config["type"] == "file" and not os.path.exists(config["path"]):
        return JSONResponse(content={"message": f"File not found: {config['path']}"}, status_code=404)

    if viewer_id:
        active_viewers[cam][viewer_id] = time.time()
        idle_since[cam] = None

    state = ffmpeg_state[cam]
    async with state["lock"]:
        if state["status"] == "running" and state["process"] and state["process"].poll() is None:
            return JSONResponse(content={"message": f"{cam} already running", "pid": state["pid"]})
        asyncio.create_task(asyncio.to_thread(start_stream_background, cam, config))
        state["status"] = "starting"
        state["started_at"] = time.time()

    return JSONResponse(content={"message": f"Starting stream for {cam}"}, status_code=202)


@app.post("/stop_stream")
async def stop_stream(data: dict):
    cam = data.get("cam", "cam1")
    if cam not in CAMERA_INPUTS:
        return JSONResponse(content={"message": f"No config for {cam}"}, status_code=404)

    state = ffmpeg_state[cam]
    async with state["lock"]:
        result = await asyncio.to_thread(stop_stream_background, cam)
    return JSONResponse(content={"message": f"Stopped {cam}, deleted {result['deleted']} files"})


@app.post("/kill_all_ffmpeg")
async def kill_all_ffmpeg():
    def _kill():
        count = 0
        for proc in psutil.process_iter(['pid', 'name']):
            try:
                name = (proc.info['name'] or "").lower()
            except Exception:
                name = ""
            if 'ffmpeg' in name:
                try:
                    proc.kill()
                    count += 1
                except Exception:
                    pass
        for cam in ffmpeg_state:
            ffmpeg_state[cam].update({"process": None, "status": "stopped", "pid": None, "started_at": None})
            idle_since[cam] = None
        return count

    count = await asyncio.to_thread(_kill)
    return JSONResponse(content={"message": f"Killed {count} ffmpeg processes"})


@app.get("/status")
async def status():
    result = {}
    for cam, st in ffmpeg_state.items():
        pid = st["pid"]
        uptime = None
        if st["started_at"]:
            uptime = int(time.time() - st["started_at"])
        if st.get("process") and st["process"].poll() is not None:
            st.update({"process": None, "pid": None, "status": "stopped", "started_at": None})
            pid = None
            uptime = None

        viewers = active_viewers.get(cam, {})
        result[cam] = {
            "status": st["status"],
            "pid": pid,
            "uptime_seconds": uptime,
            "started_at": datetime.utcfromtimestamp(st["started_at"]).isoformat() + "Z" if st["started_at"] else None,
            "viewer_count": len(viewers),
            "idle_since": datetime.utcfromtimestamp(idle_since[cam]).isoformat() + "Z" if idle_since[cam] else None
        }
    return JSONResponse(content=result)


@app.post("/heartbeat")
async def heartbeat(data: dict):
    cam = data.get("cam")
    viewer_id = data.get("viewer_id")
    if not cam or cam not in CAMERA_INPUTS or not viewer_id:
        return JSONResponse(content={"message": "Invalid camera or viewer_id"}, status_code=400)

    active_viewers[cam][viewer_id] = time.time()
    idle_since[cam] = None  # Reset idle timer immediately
    return JSONResponse(content={"message": "ok"})


@app.post("/viewer_leave")
async def viewer_leave(data: dict):
    cam = data.get("cam")
    viewer_id = data.get("viewer_id")
    if not cam or cam not in CAMERA_INPUTS or not viewer_id:
        return JSONResponse(content={"message": "Invalid camera or viewer_id"}, status_code=400)
    active_viewers[cam].pop(viewer_id, None)
    return JSONResponse(content={"message": "removed"})


async def viewer_cleanup_task():
    while True:
        now = time.time()
        for cam in CAMERA_INPUTS.keys():
            stale = [vid for vid, ts in active_viewers[cam].items() if (now - ts) > IDLE_TIMEOUT]
            for vid in stale:
                del active_viewers[cam][vid]

            if len(active_viewers[cam]) == 0:
                if idle_since[cam] is None:
                    idle_since[cam] = now
                elif (now - idle_since[cam]) > IDLE_TIMEOUT and ffmpeg_state[cam]["status"] == "running":
                    print(f"[INFO] No viewers for {cam} > {IDLE_TIMEOUT}s, stopping stream.")
                    await asyncio.to_thread(stop_stream_background, cam)
                    idle_since[cam] = None
            else:
                idle_since[cam] = None

        await asyncio.sleep(HEARTBEAT_SWEEP)


@app.on_event("startup")
async def startup_event():
    asyncio.create_task(viewer_cleanup_task())


def cleanup_on_exit():
    print("[INFO] Cleaning up FFmpeg...")
    for cam in list(ffmpeg_state.keys()):
        stop_stream_background(cam)


atexit.register(cleanup_on_exit)

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "app:app",
        host="127.0.0.1",
        port=8000,
        reload=True
    )
