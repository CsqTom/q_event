import time
import threading
from pydantic import BaseModel

import q_stream
from event_app_redis import EventApp, SyncRedisClient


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


streams: dict[str, dict] = {}
_lock = threading.Lock()
app = EventApp(group_name="video_stream_server_decorator")


@app.on_start
def on_start():
    app.sync_redis = SyncRedisClient.get_instance(app.redis_config)
    print("视频流服务已启动 (装饰器模式)...")


@app.on_stop
def on_stop():
    with _lock:
        for stream_id, stream_info in list(streams.items()):
            try:
                stream_info["reader"].release()
                print(f"[StreamReader {stream_id}] 已释放")
            except Exception as e:
                print(f"[StreamReader {stream_id}] 释放失败: {e}")
    print("视频流服务已停止")


@app.on_tick
def process_streams():
    with _lock:
        stream_items = list(streams.items())

    for stream_id, stream_info in stream_items:
        if not stream_info.get("running"):
            continue

        reader = stream_info.get("reader")
        if not reader:
            continue

        try:
            frame = reader.read(0)
            if frame is None:
                continue

            stream_info["frame_id"] += 1
            timestamp = time.time()

            frame_data = {
                "id": stream_id,
                "frame_id": stream_info["frame_id"],
                "width": frame["width"],
                "height": frame["height"],
                "format": frame.get("format", "unknown"),
                "data": frame["data"],
                "timestamp": timestamp,
            }

            print(f"[Server] 发布帧: frame_id={stream_info['frame_id']}")
            app.publish("image_frame", frame_data)

        except Exception as e:
            print(f"[StreamReader {stream_id}] 读取错误: {e}")


@app.on_idle
def heartbeat():
    with _lock:
        active_count = sum(1 for s in streams.values() if s.get("running"))
    print(f"[Heartbeat] 活跃流: {active_count}")


@app.subscribe("image_frame_processed", ImageFrameProcessed)
def on_frame_processed(data):
    if isinstance(data, dict):
        print(f"[Server] 收到客户端处理完成的帧: frame_id={data.get('frame_id')}, "
              f"客户端处理延迟={data.get('latency', 0)*1000:.2f}ms")


@app.rpc("stream_open", StreamOpenRequest, StreamOpenResponse)
def handle_stream_open(request: StreamOpenRequest) -> StreamOpenResponse:
    with _lock:
        if request.id in streams:
            return StreamOpenResponse(
                success=False,
                message=f"Stream {request.id} already exists",
                stream_id=request.id
            )

        try:
            reader = q_stream.RtmpReader()
            reader.init(request.rtmp_url, 5000)
            info = reader.info()
            print(f"[StreamReader {request.id}] 初始化成功: {info}")

            streams[request.id] = {
                "reader": reader,
                "frame_id": 0,
                "running": True,
            }

            return StreamOpenResponse(success=True, message="Stream opened successfully", stream_id=request.id)
        except Exception as e:
            print(f"[StreamReader {request.id}] 初始化失败: {e}")
            return StreamOpenResponse(success=False, message=str(e), stream_id=request.id)


@app.rpc("stream_close", StreamCloseRequest, StreamCloseResponse)
def handle_stream_close(request: StreamCloseRequest) -> StreamCloseResponse:
    with _lock:
        if request.id not in streams:
            return StreamCloseResponse(
                success=False,
                message=f"Stream {request.id} not found"
            )

        stream_info = streams.pop(request.id)
        stream_info["running"] = False
        try:
            stream_info["reader"].release()
        except Exception as e:
            print(f"[StreamReader {request.id}] 释放失败: {e}")

        return StreamCloseResponse(success=True, message=f"Stream {request.id} closed")


if __name__ == "__main__":
    app.run()
