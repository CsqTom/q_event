import time
import threading
import uuid
from typing import Optional, Callable
from pydantic import BaseModel

import q_stream
from event_app_redis import EventApp, SyncRedisClient, deserialize_data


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


class VideoStreamServer:
    def __init__(self):
        self.app = EventApp(group_name="video_stream_server")
        self.streams: dict[str, dict] = {}
        self._lock = threading.Lock()
        self._register_handlers()
        self._running = False
        self._redis = None

    def _register_handlers(self):
        self.app.rpc("stream_open", StreamOpenRequest, StreamOpenResponse)(self.handle_stream_open)
        self.app.rpc("stream_close", StreamCloseRequest, StreamCloseResponse)(self.handle_stream_close)
        self.app.subscribe("image_frame_processed", ImageFrameProcessed)(self.on_frame_processed)

    def on_frame_processed(self, data):
        if isinstance(data, dict):
            print(f"[Server] 收到客户端处理完成的帧: frame_id={data.get('frame_id')}, "
                  f"客户端处理延迟={data.get('latency', 0)*1000:.2f}ms")

    def handle_stream_open(self, request: StreamOpenRequest):
        with self._lock:
            if request.id in self.streams:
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

                self.streams[request.id] = {
                    "reader": reader,
                    "frame_id": 0,
                    "running": True,
                }

                return StreamOpenResponse(success=True, message="Stream opened successfully", stream_id=request.id)
            except Exception as e:
                print(f"[StreamReader {request.id}] 初始化失败: {e}")
                return StreamOpenResponse(success=False, message=str(e), stream_id=request.id)

    def handle_stream_close(self, request: StreamCloseRequest):
        with self._lock:
            if request.id not in self.streams:
                return StreamCloseResponse(
                    success=False,
                    message=f"Stream {request.id} not found"
                )

            stream_info = self.streams.pop(request.id)
            stream_info["running"] = False
            try:
                stream_info["reader"].release()
            except Exception as e:
                print(f"[StreamReader {request.id}] 释放失败: {e}")

            return StreamCloseResponse(success=True, message=f"Stream {request.id} closed")

    def _process_streams(self):
        with self._lock:
            stream_items = list(self.streams.items())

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

                print(f"[Server] 准备发布帧: frame_id={stream_info['frame_id']}")
                self.app.publish("image_frame", frame_data)
                print(f"[Server] 帧已发布: frame_id={stream_info['frame_id']}")

            except Exception as e:
                print(f"[StreamReader {stream_id}] 读取错误: {e}")

    def _pubsub_listen(self):
        channel_keys = [self.app._channel_key(event_type) for event_type in self.app.subscribers.keys()]
        if not channel_keys:
            return []

        pubsub = self._redis.pubsub(ignore_subscribe_messages=True)
        pubsub.subscribe(*channel_keys)

        messages = []
        for _ in range(10):
            msg = pubsub.get_message(timeout=0.01)
            if msg and msg.get("type") == "message":
                messages.append(msg)
            else:
                break

        pubsub.unsubscribe()
        pubsub.close()
        return messages

    def _stream_listen(self):
        all_events = set(self.app.rpc_handlers.keys())
        stream_keys = [self.app._stream_key(event_type) for event_type in all_events]

        if not stream_keys:
            return []

        consumer_name = f"consumer-{threading.current_thread().ident}"

        try:
            streams = {key: ">" for key in stream_keys}
            messages = self._redis.xreadgroup(
                self.app.consumer_group,
                consumer_name,
                streams,
                count=self.app.batch_size,
                block=10
            )
        except Exception as e:
            print(f"Redis Stream Read Error: {e}")
            return []

        results = []
        if messages:
            for stream_key, entries in messages:
                stream_name = stream_key.decode() if isinstance(stream_key, bytes) else stream_key
                if stream_name.startswith("event:") and stream_name.endswith(":stream"):
                    event_type = stream_name[6:-7]
                else:
                    event_type = stream_name

                for message_id, fields in entries:
                    payload = fields.get(b"payload") or fields.get("payload")
                    if payload:
                        try:
                            publish_data = deserialize_data(payload, self.app.serialization)
                            results.append((event_type, publish_data))
                        except Exception as e:
                            print(f"Data process error: {e}")

                    self._redis.xack(stream_name, self.app.consumer_group, message_id)
                    self._redis.xdel(stream_name, message_id)

        return results

    def run(self):
        print("视频流服务已启动...")

        self._redis = SyncRedisClient.get_instance(self.app.redis_config)
        self.app.sync_redis = self._redis

        all_events = set(self.app.rpc_handlers.keys())
        for event_type in all_events:
            stream_key = self.app._stream_key(event_type)
            try:
                self.app._ensure_group(stream_key, start_id="$", reset_last_id=True)
            except Exception as e:
                print(f"Ensure group error: {e}")

        print(f"[PubSub] 监听已启动，订阅: {list(self.app.subscribers.keys())}")
        print(f"[Stream] 监听已启动，RPC: {list(all_events)}")

        self._running = True

        while self._running:
            try:
                pubsub_msgs = self._pubsub_listen()
                for msg in pubsub_msgs:
                    channel = msg.get("channel")
                    payload = msg.get("data")
                    event_type = self.app._event_type_from_channel(channel)
                    if payload:
                        try:
                            publish_data = deserialize_data(payload, self.app.serialization)
                            self.app._process_event(event_type, publish_data)
                        except Exception as e:
                            print(f"PubSub process error: {e}")

                stream_msgs = self._stream_listen()
                for event_type, publish_data in stream_msgs:
                    self.app._process_event(event_type, publish_data)

                self._process_streams()

            except Exception as e:
                print(f"Main loop error: {e}")
                time.sleep(0.1)


if __name__ == "__main__":
    server = VideoStreamServer()
    server.run()
