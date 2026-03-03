import time
import threading
import os
import sys
from pydantic import BaseModel

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from even_app_dds import EventServer, EventClient

import q_stream


class StreamOpenRequest(BaseModel):
    id: str
    rtmp_url: str
    target: str


class StreamOpenResponse(BaseModel):
    success: bool
    message: str
    stream_id: str


class StreamCloseRequest(BaseModel):
    id: str


class StreamCloseResponse(BaseModel):
    success: bool
    message: str


pending_streams: dict[str, dict] = {}
active_streams: dict[str, dict] = {}
_lock = threading.Lock()

DOMAIN_ID = 0
NAMESPACE = "video_stream_dds"

server = EventServer(domain_id=DOMAIN_ID, namespace=NAMESPACE, poll_timeout_ms=0, skip_validation=True)
client = EventClient(domain_id=DOMAIN_ID, namespace=NAMESPACE, skip_validation=True)


@server.on_start
def on_start():
    print("[Server DDS] 视频流发布服务已启动...")
    print(f"[Server DDS] Endpoint: {server.endpoint}")
    threading.Thread(target=stream_manager, daemon=True).start()


@server.rpc("stream.open", StreamOpenRequest, StreamOpenResponse)
def handle_stream_open(request: StreamOpenRequest) -> dict:
    with _lock:
        if request.id in active_streams:
            return {
                "success": False,
                "message": f"Stream {request.id} already exists",
                "stream_id": request.id
            }
        if request.id in pending_streams:
            return {
                "success": False,
                "message": f"Stream {request.id} is pending",
                "stream_id": request.id
            }

        pending_streams[request.id] = {
            "rtmp_url": request.rtmp_url,
            "target": request.target
        }
        return {
            "success": True,
            "message": "Stream open request queued",
            "stream_id": request.id
        }


@server.rpc("stream.close", StreamCloseRequest, StreamCloseResponse)
def handle_stream_close(request: StreamCloseRequest) -> dict:
    with _lock:
        if request.id in pending_streams:
            del pending_streams[request.id]
            return {
                "success": True,
                "message": f"Stream {request.id} cancelled"
            }

        if request.id not in active_streams:
            return {
                "success": False,
                "message": f"Stream {request.id} not found"
            }

        stream_info = active_streams[request.id]
        target = stream_info.get("target")

        if target:
            try:
                info_result = client.call("info", {}, timeout=5.0)
                print(f"[Server DDS] Client info: {info_result}")
            except Exception as e:
                print(f"[Server DDS] 获取客户端info失败: {e}")

        stream_info["running"] = False
        return {
            "success": True,
            "message": f"Stream {request.id} closing"
        }


def stream_manager():
    while True:
        with _lock:
            for stream_id, stream_config in list(pending_streams.items()):
                del pending_streams[stream_id]
                try:
                    reader = q_stream.RtmpReader()
                    reader.init(stream_config["rtmp_url"], 5000)
                    info = reader.info()
                    print(f"[Server DDS] Stream {stream_id} 初始化成功: {info}")

                    target = stream_config["target"]

                    active_streams[stream_id] = {
                        "reader": reader,
                        "rtmp_url": stream_config["rtmp_url"],
                        "target": target,
                        "frame_id": 0,
                        "running": True,
                    }
                except Exception as e:
                    print(f"[Server DDS] Stream {stream_id} 初始化失败: {e}")

            stream_items = list(active_streams.items())

        for stream_id, stream_info in stream_items:
            if not stream_info.get("running"):
                try:
                    stream_info["reader"].release()
                    print(f"[Server DDS] Stream {stream_id} 已释放")
                except Exception as e:
                    print(f"[Server DDS] Stream {stream_id} 释放失败: {e}")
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
                    "target": stream_info.get("target"),
                }

                client.send_shm("video.frame", frame_data, timestamp=timestamp)

                if stream_info["frame_id"] % 30 == 0:
                    print(f"[Server DDS] 发送帧: frame_id={stream_info['frame_id']}")

            except Exception as e:
                print(f"[Server DDS] Stream {stream_id} 读取错误: {e}")

        time.sleep(0.001)


if __name__ == "__main__":
    server.run()
