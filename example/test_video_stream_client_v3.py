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

frame_count = 0
total_latency = 0.0
start_time = 0.0
running = True
MAX_FRAMES = 1000

SERVER_HOST = "127.0.0.1"
SERVER_PORT = 55578

CLIENT_HOST = "127.0.0.1"
CLIENT_PORT = 55588

server = EventServer(host=CLIENT_HOST, port=CLIENT_PORT, workers=2)


@server.on_start
def on_start():
    print(f"[Client V3-1] 处理服务已启动...")
    print(f"[Client V3-1] Endpoint: {server.endpoint}")


@server.rpc("info", InfoRequest, InfoResponse)
def handle_info(request: InfoRequest) -> dict:
    return {
        "name": SERVICE_NAME,
        "version": SERVICE_VERSION
    }


@server.listen("video.frame", ImageFrame)
def on_frame(data: ImageFrame):
    global frame_count, total_latency, running

    receive_timestamp = time.time()
    latency = (receive_timestamp - data.timestamp) * 1000

    frame_count += 1
    total_latency += latency

    if data.frame_id % 30 == 0:
        print(f"[Client V3-1] 处理帧: frame_id={data.frame_id}, 延迟={latency:.2f}ms, size={len(data.data)} bytes")

    if frame_count >= MAX_FRAMES:
        close_stream()


def close_stream():
    global running
    if not running:
        return
    running = False

    print("\n=== 已接收足够帧数，关闭流 ===")
    
    client = EventClient()
    try:
        close_result = client.call(
            f"{SERVER_HOST}:{SERVER_PORT}/stream.close",
            {"id": "stream-001"},
            timeout=10.0
        )
        print(f"[Client V3-1] stream.close 结果: {close_result}")
    except Exception as e:
        print(f"[Client V3-1] stream.close 错误: {e}")
    finally:
        client.close()

    print_stats()
    server.stop()


def print_stats():
    global frame_count, total_latency, start_time
    elapsed_time = time.time() - start_time
    avg_latency = (total_latency / frame_count) if frame_count > 0 else 0
    fps = frame_count / elapsed_time if elapsed_time > 0 else 0

    print("\n=== 统计信息 ===")
    print(f"总耗时: {elapsed_time:.2f}秒")
    print(f"接收帧数: {frame_count}")
    print(f"平均延迟: {avg_latency:.2f}ms")
    print(f"帧率: {fps:.2f} FPS")


def open_stream():
    global start_time
    
    client = EventClient()
    
    target = f"{CLIENT_HOST}:{CLIENT_PORT}"
    
    open_request = {
        "id": "stream-001",
        "rtmp_url": "rtmp://192.168.0.13:1936/live/test_stream",
        "target": target
    }

    print(f"[Client V3-1] 请求打开流，目标: {target}")
    
    try:
        open_result = client.call(
            f"{SERVER_HOST}:{SERVER_PORT}/stream.open",
            open_request,
            timeout=10.0
        )
        print(f"[Client V3-1] stream.open 结果: {open_result}")
        
        if open_result.get("success"):
            start_time = time.time()
            print("[Client V3-1] 流已打开，开始接收帧...")
        else:
            print("[Client V3-1] 打开流失败")
            server.stop()
    except Exception as e:
        print(f"[Client V3-1] stream.open 错误: {e}")
        server.stop()
    finally:
        client.close()


if __name__ == "__main__":
    threading.Thread(target=open_stream, daemon=True).start()
    server.run()
