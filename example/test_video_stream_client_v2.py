import time
import threading
from pydantic import BaseModel
from event_app_r2 import EventClient, EventServer


class StreamOpenRequest(BaseModel):
    id: str
    rtmp_url: str


class StreamOpenResponse(BaseModel):
    success: bool
    message: str
    stream_id: str


class StreamCloseRequest(BaseModel):
    id: str


class StreamCloseResponse(BaseModel):
    success: bool
    message: str


class ImageFrame(BaseModel):
    id: str
    frame_id: int
    width: int
    height: int
    format: str
    data: bytes
    timestamp: float


class ClientInfoRequest(BaseModel):
    who: str


class ClientInfoResponse(BaseModel):
    name: str


frame_count = 0
total_latency = 0.0
start_time = 0.0
running = True
client: EventClient = None

app = EventServer()


@app.rpc("client_info", ClientInfoRequest, ClientInfoResponse)
def info(request: ClientInfoRequest) -> ClientInfoResponse:
    return ClientInfoResponse(name="video_stream_client_v2")


def client_main():
    global frame_count, total_latency, start_time, running, client

    client = EventClient()
    start_time = time.time()

    print("[Client] 视频流客户端已启动...")

    open_request = StreamOpenRequest(
        id="stream-001",
        rtmp_url="rtmp://your-rtmp-url"
    )
    open_result = client.call("stream_open", open_request.model_dump(), timeout=10.0)
    print(f"[Client] stream_open 结果: {open_result}")

    if not open_result.get("success"):
        print("[Client] 打开流失败")
        app.stop()
        return

    def on_frame(data):
        global frame_count, total_latency

        receive_timestamp = time.time()
        frame_id = data.get("frame_id", 0)
        send_timestamp = data.get("timestamp", 0)
        latency = (receive_timestamp - send_timestamp) * 1000 if send_timestamp else 0

        frame_count += 1
        total_latency += latency

        print(f"[Client] 接收帧: frame_id={frame_id}, 延迟={latency:.2f}ms")

        if frame_count >= 100:
            close_stream()

    def close_stream():
        global running
        if not running:
            return
        running = False

        print("\n=== 已接收足够帧数，关闭流 ===")
        close_request = StreamCloseRequest(id="stream-001")
        try:
            close_result = client.call("stream_close", close_request.model_dump(), timeout=10.0)
            print(f"[Client] stream_close 结果: {close_result}")
        except Exception as e:
            print(f"[Client] stream_close 错误: {e}")

        print_stats()
        app.stop()

    def print_stats():
        global frame_count, total_latency, start_time
        elapsed_time = time.time() - start_time
        avg_latency = (total_latency / frame_count) if frame_count > 0 else 0

        print("\n=== 统计信息 ===")
        print(f"总耗时: {elapsed_time:.2f}秒")
        print(f"接收帧数: {frame_count}")
        print(f"平均延迟: {avg_latency:.2f}ms")

    client.subscribe("image_frame", on_frame)


if __name__ == "__main__":
    threading.Thread(target=client_main, daemon=True).start()
    app.run()
