# EventServer 与 EventClient 使用指南

基于 ZeroMQ 的高性能事件服务框架。

## 核心概念

| 模式 | 服务端 | 客户端 | 用途 |
|------|--------|--------|------|
| **RPC** | `@server.rpc(topic, req_model, resp_model)` | `client.call(url, data)` | 请求-响应，需要回复 |
| **Listen** | `@server.listen(topic, model)` | `client.send(url, data)` | 单向发送，高性能，无响应 |

## URL 格式

```
[target]/topic
```

- `target`: 目标地址，如 `127.0.0.1:5558`（可省略，使用 community 默认值）
- `topic`: 主题/路径

**简化写法**（设置 community 后）：
```python
client = EventClient(community="127.0.0.1:5558")
client.send("video.frame", data)      # 使用默认 community
client.send("/video.frame", data)    # 同样可用
```

## EventServer

### 初始化

```python
from event_app_z3 import EventServer, EventClient
from pydantic import BaseModel

server = EventServer(
    host="127.0.0.1",      # 绑定地址
    port=5558,              # 绑定端口
    workers=4,               # 线程池大小
    skip_validation=False,  # 是否跳过 Pydantic 验证
)
```

### 注册 RPC 处理器

```python
class CreateUserReq(BaseModel):
    name: str
    age: int

class CreateUserResp(BaseModel):
    id: int
    name: str

@server.rpc("user.create", CreateUserReq, CreateUserResp)
def create_user(request: CreateUserReq) -> dict:
    return {
        "id": 1,
        "name": request.name
    }
```

### 注册 Listen 处理器

```python
class ImageFrame(BaseModel):
    frame_id: int
    data: bytes

@server.listen("video.frame", ImageFrame)
def on_frame(data: ImageFrame):
    print(f"收到帧: {data.frame_id}")
```

### 生命周期钩子

```python
@server.on_start
def on_start():
    print("服务启动")

@server.on_stop
def on_stop():
    print("服务停止")
```

### 启动服务

```python
server.run()
```

### 属性

```python
print(server.endpoint)  # 获取端点地址，如 tcp://127.0.0.1:5558
```

---

## EventClient

### 初始化

```python
client = EventClient(
    community="127.0.0.1:5558",  # 默认目标地址
    skip_validation=False,
)
```

### RPC 调用

```python
result = client.call("user.create", {"name": "Alice", "age": 25}, timeout=10.0)
print(result)  # {"id": 1, "name": "Alice"}
```

### Send 发送

```python
client.send("video.frame", {"frame_id": 1, "data": frame_bytes})
```

### URL 写法

```python
# 完整写法
client.call("192.168.1.100:5558/user.create", data)

# 使用默认 community（设置 community 参数后）
client.call("user.create", data)
client.call("/user.create", data)

# 发送到不同目标
client.call("192.168.1.100:5558/user.create", data)
```

### 关闭客户端

```python
client.close()
```

---

## 性能对比

| 模式 | 吞吐量 | 适用场景 |
|------|--------|----------|
| RPC | ~250 MB/s | 需要确认结果 |
| Send | ~400 MB/s | 高性能推送，无需确认 |

---

## 完整示例

### 服务端

```python
from event_app_z3 import EventServer, EventClient
from pydantic import BaseModel

class ImageFrame(BaseModel):
    frame_id: int
    data: bytes

server = EventServer(host="127.0.0.1", port=5558)

@server.listen("video.frame", ImageFrame)
def on_frame(data: ImageFrame):
    print(f"收到帧: {data.frame_id}")

server.run()
```

### 客户端

```python
from event_app_z3 import EventClient

client = EventClient(community="127.0.0.1:5558")

# 发送帧
client.send("video.frame", {
    "frame_id": 1,
    "data": b"..."
})

client.close()
```

---

## IPC 支持

Linux 系统自动使用 IPC 传输（性能更高）：

```python
# Linux: 自动使用 ipc:///tmp/event_5558.sock
server = EventServer(host="127.0.0.1", port=5558)

# Windows: 使用 tcp://127.0.0.1:5558
```

---

## 配置参数

### EventServer

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `host` | `"127.0.0.1"` | 绑定地址 |
| `port` | `5558` | 绑定端口 |
| `workers` | `4` | 线程池大小 |
| `serialization` | `"msgpack"` | 序列化方式 |
| `skip_validation` | `False` | 跳过 Pydantic 验证 |
| `tcp_send_buffer` | 4MB | TCP 发送缓冲区 |
| `tcp_recv_buffer` | 4MB | TCP 接收缓冲区 |
| `sndhwm` | `1000` | 发送高水位 |
| `rcvhwm` | `1000` | 接收高水位 |

### EventClient

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `community` | `"127.0.0.1"` | 默认目标地址 |
| `serialization` | `"msgpack"` | 序列化方式 |
| `skip_validation` | `False` | 跳过 Pydantic 验证 |
| `tcp_send_buffer` | 4MB | TCP 发送缓冲区 |
| `tcp_recv_buffer` | 4MB | TCP 接收缓冲区 |
| `sndhwm` | `1000` | 发送高水位 |
| `rcvhwm` | `1000` | 接收高水位 |
