## 编译前
每次rust新的更改都记得变更pyproject.toml的version值如: 0.1.{时间戳} 必须要记得！！！

- 编译指令  
  uv run --active maturin build --release
- 重新安装wheel包  
  uv pip install --force-reinstall "xx/q_event-0.1.0-cp311-cp311-win_amd64.whl"

## redis
连接到redis服务器端口：6380，配置文件 E:\project\python\all_github\event_app\redis_no_rdb.conf 内容如下：
```
bind 127.0.0.1
port 6380
protected-mode yes
save ""
appendonly no
dir "e:\\project\\python\\all_try\\try_event_app"
client-output-buffer-limit pubsub 0 0 0
```
指令 redis-server "E:/project/python/all_github/q_event/redis_no_rdb.conf"

## 使用方法
### 装饰器示例
详细见 example\test_video_stream_redis_server_decorator.py
```python
from q_event import 

@event_decorator("test_event")
def test_event_handler(event_data):
    print(f"Received event: {event_data}")
```

## V1版本
### 动态变更示例：
详细见 example\test_video_stream_redis_server.py
```python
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
```

## V2版本
见 README_V2.md

## 高频场景可以使用二进制消息
字段 大小 说明 
\x01 1B 二进制消息标识 
meta_len 4B (uint32) 
meta 数据长度 
meta variable 序列化的元数据 
binary_payload variable 二进制帧数据