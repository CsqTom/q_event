import time
import threading
from pydantic import BaseModel

from event_app_z3 import EventServer, EventClient


class ImageFrame(BaseModel):
    id: str
    frame_id: int
    width: int
    height: int
    format: str
    data: bytes
    timestamp: float


class InfoRequest(BaseModel):
    pass


class InfoResponse(BaseModel):
    name: str
    version: str


SERVICE_NAME = "VideoStreamClient"
SERVICE_VERSION = "3.1.0"

SERVER_HOST = "127.0.0.1"
SERVER_PORT = 55578
CLIENT_HOST = "127.0.0.1"
CLIENT_PORT = 55588

frame_count = 0
total_latency = 0.0
start_time = 0.0
running = True
MAX_FRAMES = 1000

server = EventServer(host=CLIENT_HOST, port=CLIENT_PORT, workers=2)
client = EventClient(community=f"{SERVER_HOST}:{SERVER_PORT}")


@server.on_start
def on_start():
    print(f"[Client V3] 处理服务已启动...")
    print(f"[Client V3] Endpoint: {server.endpoint}")


@server.rpc("info", InfoRequest, InfoResponse)
def handle_info(request: InfoRequest) -> dict:
    return {"name": SERVICE_NAME, "version": SERVICE_VERSION}


@server.listen("video.frame", ImageFrame)
def on_frame(data: ImageFrame):
    global frame_count, total_latency, running

    latency = (time.time() - data.timestamp) * 1000
    frame_count += 1
    total_latency += latency

    if data.frame_id % 30 == 0:
        print(f"[Client V3] 帧: frame_id={data.frame_id}, 延迟={latency:.2f}ms, size={len(data.data)} bytes")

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
        print(f"[Client V3] stream.close: {close_result}")
    except Exception as e:
        print(f"[Client V3] stream.close 错误: {e}")

    elapsed = time.time() - start_time
    print(f"\n=== 统计信息 ===")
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
            "rtmp_url": "rtmp://192.168.0.13:1936/live/test_stream",
            "target": f"{CLIENT_HOST}:{CLIENT_PORT}"
        }, timeout=10.0)
        print(f"[Client V3] stream.open: {open_result}")

        if open_result.get("success"):
            start_time = time.time()
            print("[Client V3] 流已打开，开始接收帧...")
        else:
            print("[Client V3] 打开流失败")
            server.stop()
    except Exception as e:
        print(f"[Client V3] stream.open 错误: {e}")
        server.stop()


if __name__ == "__main__":
    threading.Thread(target=open_stream, daemon=True).start()
    server.run()
    client.close()
