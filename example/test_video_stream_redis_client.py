import time
import threading
from q_log.log_nb import logger
from typing import Optional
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


class VideoStreamClient:
    def __init__(self):
        self.app = EventApp(group_name="video_stream_client")
        self.frame_count = 0
        self.start_time = 0
        self.total_latency = 0.0
        self._register_handlers()

    def _register_handlers(self):
        self.app.subscribe("image_frame", ImageFrame)(self.on_frame)

    def on_frame(self, data):
        receive_timestamp = time.time()

        if hasattr(data, "model_dump"):
            data_dict = data.model_dump()
        elif isinstance(data, dict):
            data_dict = data
        else:
            data_dict = {}

        frame_timestamp = data_dict.get("timestamp", receive_timestamp)
        latency = receive_timestamp - frame_timestamp

        self.frame_count += 1
        self.total_latency += latency

        print(f"[Client] 接收帧: frame_id={data_dict.get('frame_id')}, "
              f"服务端时间戳={frame_timestamp:.4f}, "
              f"客户端接收时间={receive_timestamp:.4f}, "
              f"延迟={latency*1000:.2f}ms")

        self.app.publish("image_frame_processed", {
            "stream_id": data_dict.get("id"),
            "frame_id": data_dict.get("frame_id"),
            "process_timestamp": receive_timestamp,
            "latency": latency,
        })

    def run(self):
        listener_thread = threading.Thread(target=self.app._listen_loop, daemon=True)
        listener_thread.start()

        time.sleep(1)

        print("\n=== 发起 stream_open RPC 调用 ===")
        self.start_time = time.time()

        open_request = StreamOpenRequest(
            id="stream-001",
            rtmp_url="rtmp://127.0.0.1:1935/live/test_stream"
        )

        open_result = self.app.get("stream_open", open_request.model_dump(), timeout=10.0)
        print(f"stream_open 结果: {open_result}")

        if not open_result.get("success"):
            print("打开视频流失败，退出")
            return

        time.sleep(10)

        print("\n=== 发起 stream_close RPC 调用 ===")
        close_request = StreamCloseRequest(id="stream-001")

        close_result = self.app.get("stream_close", close_request.model_dump(), timeout=10.0)
        print(f"stream_close 结果: {close_result}")

        time.sleep(2)

        elapsed_time = time.time() - self.start_time
        avg_latency = (self.total_latency / self.frame_count * 1000) if self.frame_count > 0 else 0

        print("\n=== 统计信息 ===")
        print(f"总耗时: {elapsed_time:.2f}秒")
        print(f"接收帧数: {self.frame_count}")
        print(f"平均延迟: {avg_latency:.2f}ms")


if __name__ == "__main__":
    client = VideoStreamClient()
    client.run()
