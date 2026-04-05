"""
Multi-Node Serial Communication Simulator — FastAPI Backend
Handles message routing, collision detection, ACK/NACK, and real-time WebSocket updates.
"""

from contextlib import asynccontextmanager

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse
from pydantic import BaseModel
from typing import Optional
import asyncio
import random
import time
import json
import os


@asynccontextmanager
async def lifespan(app: FastAPI):
    yield
    global auto_sim_running, auto_sim_task
    auto_sim_running = False
    if auto_sim_task:
        t = auto_sim_task
        auto_sim_task = None
        t.cancel()
        try:
            await t
        except asyncio.CancelledError:
            pass


app = FastAPI(title="Serial Communication Simulator", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# ── Data Models ──────────────────────────────────────────────────────────────

class SendRequest(BaseModel):
    source: int          # 0-3
    destination: int     # 0-3
    message: str
    baud_rate: int = 9600  # 9600 or 115200

class LogEntry(BaseModel):
    timestamp: float
    source: int
    destination: int
    message: str
    status: str          # "delivered", "ack", "nack", "collision"
    baud_rate: int

# ── State ────────────────────────────────────────────────────────────────────

nodes = {
    0: {"id": 0, "name": "Node A", "status": "idle"},
    1: {"id": 1, "name": "Node B", "status": "idle"},
    2: {"id": 2, "name": "Node C", "status": "idle"},
    3: {"id": 3, "name": "Node D", "status": "idle"},
}

communication_log: list[dict] = []
collision_count = 0
total_transmissions = 0
bus_busy = False
bus_lock = asyncio.Lock()
auto_sim_task: Optional[asyncio.Task] = None
auto_sim_running = False
current_baud_rate = 9600

# Cumulative time the bus carried bits (successful frames); used for utilization %.
session_started_at = time.time()
total_bus_air_time = 0.0

# ── WebSocket Manager ────────────────────────────────────────────────────────

class ConnectionManager:
    def __init__(self):
        self.active_connections: list[WebSocket] = []

    async def connect(self, ws: WebSocket):
        await ws.accept()
        self.active_connections.append(ws)

    def disconnect(self, ws: WebSocket):
        if ws in self.active_connections:
            self.active_connections.remove(ws)

    async def broadcast(self, data: dict):
        dead = []
        for conn in self.active_connections:
            try:
                await conn.send_json(data)
            except Exception:
                dead.append(conn)
        for d in dead:
            self.disconnect(d)

manager = ConnectionManager()

# ── Helpers ──────────────────────────────────────────────────────────────────

def transmission_delay(baud_rate: int, message: str) -> float:
    """Simulate UART transmission time: bits / baud_rate.
    Each character = 10 bits (1 start + 8 data + 1 stop)."""
    bits = len(message) * 10
    return bits / baud_rate


def compute_bus_utilization() -> int:
    """Share of session time spent transmitting bits on the bus (0–100%)."""
    elapsed = time.time() - session_started_at
    if elapsed < 0.5:
        return 0
    return min(100, int((total_bus_air_time / elapsed) * 100))


async def broadcast_state():
    """Push full state snapshot to all WS clients."""
    await manager.broadcast({
        "type": "state",
        "nodes": nodes,
        "collision_count": collision_count,
        "total_transmissions": total_transmissions,
        "bus_busy": bus_busy,
        "bus_utilization": compute_bus_utilization(),
        "auto_sim": auto_sim_running,
        "baud_rate": current_baud_rate,
    })

async def process_message(source: int, destination: int, message: str, baud_rate: int):
    """Core transmission logic with collision detection."""
    global collision_count, total_transmissions, bus_busy, total_bus_air_time

    async with bus_lock:
        was_busy = bus_busy
        if was_busy:
            # ── Collision! ───────────────────────────────────────────────
            collision_count += 1
            total_transmissions += 1
            nodes[source]["status"] = "error"
            entry = {
                "timestamp": time.time(),
                "source": source,
                "destination": destination,
                "message": message,
                "status": "collision",
                "baud_rate": baud_rate,
            }
            communication_log.append(entry)
            await manager.broadcast({"type": "collision", **entry})
            await broadcast_state()
            # Back-off
            await asyncio.sleep(random.uniform(0.3, 0.8))
            nodes[source]["status"] = "idle"
            await broadcast_state()
            return entry

        bus_busy = True

    # ── Transmit ─────────────────────────────────────────────────────────
    nodes[source]["status"] = "active"
    delay = transmission_delay(baud_rate, message)
    # Cap delay for UX (min 0.4s, max 2s)
    delay = max(0.4, min(delay, 2.0))

    total_transmissions += 1
    await broadcast_state()

    # Notify: packet begins
    await manager.broadcast({
        "type": "packet_start",
        "source": source,
        "destination": destination,
        "message": message,
        "duration": delay,
        "baud_rate": baud_rate,
    })

    await asyncio.sleep(delay)

    # Bits are off the wire; free the bus before ACK / UI tail (avoids false collisions).
    total_bus_air_time += delay
    async with bus_lock:
        bus_busy = False

    # Determine ACK/NACK (small random NACK chance ~8 %)
    ack = random.random() > 0.08
    status = "ack" if ack else "nack"
    nodes[destination]["status"] = "active"
    nodes[source]["status"] = "idle"

    entry = {
        "timestamp": time.time(),
        "source": source,
        "destination": destination,
        "message": message,
        "status": status,
        "baud_rate": baud_rate,
    }
    communication_log.append(entry)

    await manager.broadcast({"type": "packet_end", **entry})

    # Brief receiver active indicator
    await asyncio.sleep(0.2)
    nodes[destination]["status"] = "idle"

    await broadcast_state()
    return entry

# ── Auto Simulation ──────────────────────────────────────────────────────────

SAMPLE_MESSAGES = [
    "HELLO", "PING", "STATUS?", "TEMP=23.5", "OK", "ACK",
    "DATA:0xFF", "REQ_ID", "SYNC", "RESET", "READ_REG",
    "SET_MODE:1", "HEARTBEAT", "CAL_START", "LOG_ON",
]

async def auto_simulation_loop():
    global auto_sim_running
    try:
        while auto_sim_running:
            src = random.randint(0, 3)
            dst = random.choice([i for i in range(4) if i != src])
            msg = random.choice(SAMPLE_MESSAGES)
            asyncio.create_task(process_message(src, dst, msg, current_baud_rate))
            await asyncio.sleep(random.uniform(1.0, 3.0))
    except asyncio.CancelledError:
        auto_sim_running = False
        raise

# ── REST Endpoints ───────────────────────────────────────────────────────────

@app.post("/send")
async def send_message(req: SendRequest):
    if req.source == req.destination:
        return {"error": "Source and destination must differ"}
    if req.source not in nodes or req.destination not in nodes:
        return {"error": "Invalid node ID (0-3)"}
    entry = await process_message(req.source, req.destination, req.message, req.baud_rate)
    return entry

@app.get("/logs")
async def get_logs():
    return communication_log[-200:]  # last 200

@app.get("/state")
async def get_state():
    return {
        "nodes": nodes,
        "collision_count": collision_count,
        "total_transmissions": total_transmissions,
        "bus_busy": bus_busy,
        "bus_utilization": compute_bus_utilization(),
        "auto_sim": auto_sim_running,
        "baud_rate": current_baud_rate,
    }

@app.post("/auto-sim/{action}")
async def toggle_auto_sim(action: str):
    global auto_sim_running, auto_sim_task
    if action == "start":
        if not auto_sim_running:
            auto_sim_running = True
            auto_sim_task = asyncio.create_task(auto_simulation_loop())
        return {"auto_sim": True}
    elif action == "stop":
        auto_sim_running = False
        if auto_sim_task:
            t = auto_sim_task
            auto_sim_task = None
            t.cancel()
            try:
                await t
            except asyncio.CancelledError:
                pass
        return {"auto_sim": False}
    return {"error": "Use /auto-sim/start or /auto-sim/stop"}

@app.post("/reset")
async def reset():
    global collision_count, total_transmissions, bus_busy, auto_sim_running, auto_sim_task
    global session_started_at, total_bus_air_time
    auto_sim_running = False
    if auto_sim_task:
        t = auto_sim_task
        auto_sim_task = None
        t.cancel()
        try:
            await t
        except asyncio.CancelledError:
            pass
    collision_count = 0
    total_transmissions = 0
    bus_busy = False
    session_started_at = time.time()
    total_bus_air_time = 0.0
    communication_log.clear()
    for n in nodes.values():
        n["status"] = "idle"
    await broadcast_state()
    return {"status": "reset"}

@app.post("/baud-rate/{rate}")
async def set_baud_rate(rate: int):
    global current_baud_rate
    if rate not in (9600, 115200):
        return {"error": "Supported rates: 9600, 115200"}
    current_baud_rate = rate
    await broadcast_state()
    return {"baud_rate": current_baud_rate}

# ── WebSocket ────────────────────────────────────────────────────────────────

@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await manager.connect(ws)
    # push initial state
    await broadcast_state()
    try:
        while True:
            data = await ws.receive_text()
            # Client can send commands over WS too
            try:
                cmd = json.loads(data)
                if cmd.get("action") == "send":
                    asyncio.create_task(process_message(
                        cmd["source"], cmd["destination"],
                        cmd["message"], cmd.get("baud_rate", current_baud_rate)
                    ))
            except json.JSONDecodeError:
                pass
    except WebSocketDisconnect:
        manager.disconnect(ws)
    except Exception:
        manager.disconnect(ws)

# ── Serve Frontend ───────────────────────────────────────────────────────────

FRONTEND_DIR = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "frontend"))

@app.get("/")
async def serve_index():
    return FileResponse(os.path.join(FRONTEND_DIR, "index.html"))

app.mount("/static", StaticFiles(directory=FRONTEND_DIR), name="static")
