import time
import threading
import os
import sys
from pydantic import BaseModel

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from even_app_dds import EventServer, EventClient


class ImageFrame(BaseModel):
    id: str
    frame_id: int
    width: int
    height: int
    format: str
    data: bytes
    timestamp: float
    target: str | None = None


class InfoRequest(BaseModel):
    pass


class InfoResponse(BaseModel):
    name: str
    version: str


SERVICE_NAME = "VideoStreamClient"
SERVICE_VERSION = "3.1.0"

DOMAIN_ID = 0
NAMESPACE = "video_stream_dds"
CLIENT_TARGET = "client-001"

frame_count = 0
total_latency = 0.0
start_time = 0.0
running = True
MAX_FRAMES = 90

server = EventServer(domain_id=DOMAIN_ID, namespace=NAMESPACE, poll_timeout_ms=0, skip_validation=True)
client = EventClient(domain_id=DOMAIN_ID, namespace=NAMESPACE, skip_validation=True)


@server.on_start
def on_start():
    print("[Client DDS] 处理服务已启动...")
    print(f"[Client DDS] Endpoint: {server.endpoint}")


@server.rpc("info", InfoRequest, InfoResponse)
def handle_info(request: InfoRequest) -> dict:
    return {"name": SERVICE_NAME, "version": SERVICE_VERSION}


@server.listen_shm("video.frame", copy=False)
def on_frame(payload: dict):
    global frame_count, total_latency, running

    data = payload if isinstance(payload, dict) else {}
    target = data.get("target")
    if target and target != CLIENT_TARGET:
        return

    timestamp = data.get("timestamp") or 0.0
    latency = (time.time() - timestamp) * 1000 if timestamp else 0.0
    frame_count += 1
    total_latency += latency

    frame_id = data.get("frame_id", 0)
    frame_data = data.get("data") or b""
    if frame_id % 30 == 0:
        print(f"[Client DDS] 帧: frame_id={frame_id}, 延迟={latency:.2f}ms, size={len(frame_data)} bytes")

    if frame_count >= MAX_FRAMES:
        close_stream()


def close_stream():
    global running
    if not running:
        return
    running = False

    print("\n=== 已接收足够帧数，关闭流 ===")
    try:
        close_result = client.call("stream.close", {"id": "stream-001"}, timeout=10.0)
        print(f"[Client DDS] stream.close: {close_result}")
    except Exception as e:
        print(f"[Client DDS] stream.close 错误: {e}")

    elapsed = time.time() - start_time
    print("\n=== 统计信息 ===")
    print(f"总耗时: {elapsed:.2f}秒")
    print(f"接收帧数: {frame_count}")
    print(f"平均延迟: {(total_latency / frame_count):.2f}ms")
    print(f"帧率: {(frame_count / elapsed):.2f} FPS")

    server.stop()


def open_stream():
    global start_time
    try:
        open_result = client.call("stream.open", {
            "id": "stream-001",
            "rtmp_url": "rtmp://localhost:1935/live/example",
            # "rtmp_url": "rtmp://127.0.0.1:1936/live/test_stream",
            "target": CLIENT_TARGET,
        }, timeout=10.0)
        print(f"[Client DDS] stream.open: {open_result}")

        if open_result.get("success"):
            start_time = time.time()
            print("[Client DDS] 流已打开，开始接收帧...")
        else:
            print("[Client DDS] 打开流失败")
            server.stop()
    except Exception as e:
        print(f"[Client DDS] stream.open 错误: {e}")
        server.stop()


if __name__ == "__main__":
    threading.Thread(target=open_stream, daemon=True).start()
    server.run()
    client.close()
