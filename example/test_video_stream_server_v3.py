import time
import threading
from pydantic import BaseModel

from event_app_z3 import EventServer, EventClient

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

SERVER_HOST = "127.0.0.1"
SERVER_PORT = 55578

server = EventServer(host=SERVER_HOST, port=SERVER_PORT, workers=4)


@server.on_start
def on_start():
    print(f"[Server V3-1] 视频流发布服务已启动...")
    print(f"[Server V3-1] Endpoint: {server.endpoint}")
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
                client = EventClient(community=target)
                info_result = client.call(f"{target}/info", {}, timeout=5.0)
                print(f"[Server V3-1] Client info: {info_result}")
                client.close()
            except Exception as e:
                print(f"[Server V3-1] 获取客户端info失败: {e}")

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
                    print(f"[Server V3-1] Stream {stream_id} 初始化成功: {info}")
                    
                    target = stream_config["target"]
                    client = EventClient(community=target)
                    
                    active_streams[stream_id] = {
                        "reader": reader,
                        "rtmp_url": stream_config["rtmp_url"],
                        "target": target,
                        "client": client,
                        "frame_id": 0,
                        "running": True,
                    }
                except Exception as e:
                    print(f"[Server V3-1] Stream {stream_id} 初始化失败: {e}")

            stream_items = list(active_streams.items())

        for stream_id, stream_info in stream_items:
            if not stream_info.get("running"):
                try:
                    stream_info["reader"].release()
                    stream_info["client"].close()
                    print(f"[Server V3-1] Stream {stream_id} 已释放")
                except Exception as e:
                    print(f"[Server V3-1] Stream {stream_id} 释放失败: {e}")
                with _lock:
                    if stream_id in active_streams:
                        del active_streams[stream_id]
                continue

            reader = stream_info.get("reader")
            client = stream_info.get("client")
            if not reader or not client:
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

                target = stream_info["target"]
                client.send(f"{target}/video.frame", frame_data)

                if stream_info["frame_id"] % 30 == 0:
                    print(f"[Server V3-1] 发送帧到 {target}: frame_id={stream_info['frame_id']}")

            except Exception as e:
                print(f"[Server V3-1] Stream {stream_id} 读取错误: {e}")

        time.sleep(0.001)


if __name__ == "__main__":
    server.run()
