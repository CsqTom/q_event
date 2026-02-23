import time
import threading
from pydantic import BaseModel
from event_app_r2 import EventServer, EventClient

import q_stream

class ClientInfoRequest(BaseModel):
    who: str

class InfoResponse(BaseModel):
    name: str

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


pending_streams: dict[str, str] = {}
active_streams: dict[str, dict] = {}
_lock = threading.Lock()
server = EventServer()


@server.on_start
def on_start():
    print("[Server] 视频流服务已启动...")
    threading.Thread(target=stream_manager, daemon=True).start()


@server.rpc("stream_open", StreamOpenRequest, StreamOpenResponse)
def handle_stream_open(request: StreamOpenRequest) -> StreamOpenResponse:
    with _lock:
        if request.id in active_streams:
            return StreamOpenResponse(
                success=False,
                message=f"Stream {request.id} already exists",
                stream_id=request.id
            )
        if request.id in pending_streams:
            return StreamOpenResponse(
                success=False,
                message=f"Stream {request.id} is pending",
                stream_id=request.id
            )

        pending_streams[request.id] = request.rtmp_url
        return StreamOpenResponse(
            success=True,
            message="Stream open request queued",
            stream_id=request.id
        )




@server.rpc("stream_close", StreamCloseRequest, StreamCloseResponse)
def handle_stream_close(request: StreamCloseRequest) -> StreamCloseResponse:
    with _lock:
        client = EventClient()
        info = client.call("client_info", ClientInfoRequest(who="server"))
        print(f"[Server] 收到客户端 {info} 的关闭请求")

        if request.id in pending_streams:
            del pending_streams[request.id]
            return StreamCloseResponse(
                success=True,
                message=f"Stream {request.id} cancelled"
            )

        if request.id not in active_streams:
            return StreamCloseResponse(
                success=False,
                message=f"Stream {request.id} not found"
            )

        active_streams[request.id]["running"] = False
        return StreamCloseResponse(
            success=True,
            message=f"Stream {request.id} closing"
        )


def stream_manager():
    client = EventClient()

    while True:
        with _lock:
            for stream_id, rtmp_url in list(pending_streams.items()):
                del pending_streams[stream_id]
                try:
                    reader = q_stream.RtmpReader()
                    reader.init(rtmp_url, 5000)
                    info = reader.info()
                    print(f"[Server] Stream {stream_id} 初始化成功: {info}")
                    active_streams[stream_id] = {
                        "reader": reader,
                        "rtmp_url": rtmp_url,
                        "frame_id": 0,
                        "running": True,
                    }
                except Exception as e:
                    print(f"[Server] Stream {stream_id} 初始化失败: {e}")

            stream_items = list(active_streams.items())

        for stream_id, stream_info in stream_items:
            if not stream_info.get("running"):
                try:
                    stream_info["reader"].release()
                    print(f"[Server] Stream {stream_id} 已释放")
                except Exception as e:
                    print(f"[Server] Stream {stream_id} 释放失败: {e}")
                with _lock:
                    if stream_id in active_streams:
                        del active_streams[stream_id]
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
                client.publish("image_frame", frame_data)

            except Exception as e:
                print(f"[Server] Stream {stream_id} 读取错误: {e}")

        time.sleep(0.001)


if __name__ == "__main__":
    server.run()
