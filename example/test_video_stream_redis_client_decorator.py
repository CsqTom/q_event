import time
import threading
from pydantic import BaseModel

from event_app_redis import EventApp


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


class ImageFrameProcessed(BaseModel):
    stream_id: str
    frame_id: int
    process_timestamp: float
    latency: float


frame_count = 0
total_latency = 0.0
start_time = 0.0
stream_opened = False
app = EventApp(group_name="video_stream_client_decorator")


@app.on_start
def on_start():
    global start_time
    start_time = time.time()
    print("视频流客户端已启动 (装饰器模式)...")


@app.on_stop
def on_stop():
    global frame_count, total_latency, start_time
    elapsed_time = time.time() - start_time
    avg_latency = (total_latency / frame_count * 1000) if frame_count > 0 else 0

    print("\n=== 统计信息 ===")
    print(f"总耗时: {elapsed_time:.2f}秒")
    print(f"接收帧数: {frame_count}")
    print(f"平均延迟: {avg_latency:.2f}ms")
    print("视频流客户端已停止")


@app.on_idle
def check_and_run_client():
    global stream_opened, frame_count

    if stream_opened and frame_count >= 100:
        print("\n=== 已接收足够帧数，关闭流 ===")
        close_request = StreamCloseRequest(id="stream-001")
        close_result = app.get("stream_close", close_request.model_dump(), timeout=10.0)
        print(f"stream_close 结果: {close_result}")
        app.stop()


@app.subscribe("image_frame", ImageFrame)
def on_frame(data):
    global frame_count, total_latency
    
    receive_timestamp = time.time()

    if hasattr(data, "model_dump"):
        data_dict = data.model_dump()
    elif isinstance(data, dict):
        data_dict = data
    else:
        data_dict = {}

    frame_timestamp = data_dict.get("timestamp", receive_timestamp)
    latency = receive_timestamp - frame_timestamp

    frame_count += 1
    total_latency += latency

    print(f"[Client] 接收帧: frame_id={data_dict.get('frame_id')}, "
          f"延迟={latency*1000:.2f}ms")

    app.publish("image_frame_processed", {
        "stream_id": data_dict.get("id"),
        "frame_id": data_dict.get("frame_id"),
        "process_timestamp": receive_timestamp,
        "latency": latency,
    })


@app.on_tick
def open_stream_on_first_tick():
    global stream_opened
    
    if stream_opened:
        return
    
    print("\n=== 发起 stream_open RPC 调用 ===")
    open_request = StreamOpenRequest(
        id="stream-001",
        rtmp_url="rtmp://127.0.0.1:1935/live/test_stream"
    )

    open_result = app.get("stream_open", open_request.model_dump(), timeout=10.0)
    print(f"stream_open 结果: {open_result}")

    if open_result.get("success"):
        stream_opened = True
        print("视频流已打开，开始接收帧...")
    else:
        print("打开视频流失败，退出")
        app.stop()


if __name__ == "__main__":
    app.run()
