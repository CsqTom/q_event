import os
import pickle
import uuid
import time
import threading
from typing import Any, Callable, Optional, Dict, List

import redis
from redis import ConnectionPool
from pydantic import BaseModel, ValidationError

try:
    import msgpack
    import msgpack_numpy as m
    m.patch()
    HAS_MSGPACK = True
except ImportError:
    HAS_MSGPACK = False


DEFAULT_REDIS_CONFIG = {
    "host": "127.0.0.1",
    "port": 6380,
    "db": 0,
    "decode_responses": False,
    "max_connections": 50
}

SERIALIZATION_MSGPACK = "msgpack"
SERIALIZATION_PICKLE = "pickle"
DEFAULT_SERIALIZATION = SERIALIZATION_MSGPACK if HAS_MSGPACK else SERIALIZATION_PICKLE


def serialize_data(data: Any, method: str = DEFAULT_SERIALIZATION) -> bytes:
    if method == SERIALIZATION_MSGPACK and HAS_MSGPACK:
        return msgpack.packb(data, use_bin_type=True)
    return pickle.dumps(data)


def deserialize_data(data_bytes: bytes, method: str = DEFAULT_SERIALIZATION) -> Any:
    if method == SERIALIZATION_MSGPACK and HAS_MSGPACK:
        return msgpack.unpackb(data_bytes, raw=False)
    return pickle.loads(data_bytes)


class EventSchemaError(ValueError):
    pass


_connection_pool: Optional[ConnectionPool] = None


def _get_connection_pool(redis_config: dict = None) -> ConnectionPool:
    global _connection_pool
    if _connection_pool is None:
        config = {**DEFAULT_REDIS_CONFIG, **(redis_config or {})}
        _connection_pool = ConnectionPool(**config)
    return _connection_pool


def _get_redis(redis_config: dict = None) -> redis.Redis:
    return redis.Redis(connection_pool=_get_connection_pool(redis_config))


def _stream_key(event_type: str) -> str:
    return f"event:{event_type}:stream"


def _channel_key(event_type: str) -> str:
    return f"event:{event_type}:channel"


def _event_type_from_channel(channel) -> str:
    if isinstance(channel, bytes):
        channel = channel.decode()
    prefix = "event:"
    suffix = ":channel"
    if channel.startswith(prefix) and channel.endswith(suffix):
        return channel[len(prefix):-len(suffix)]
    return channel


class EventServer:
    def __init__(
        self,
        redis_config: dict = None,
        group_name: str = "event_app_group",
        serialization: str = DEFAULT_SERIALIZATION,
        poll_timeout_ms: int = 50,
    ):
        self.redis_config = redis_config or DEFAULT_REDIS_CONFIG
        self.group_name = group_name
        self.serialization = serialization
        self.poll_timeout_ms = poll_timeout_ms

        self.subscribers: Dict[str, List[Callable]] = {}
        self.rpc_handlers: Dict[str, Callable] = {}
        self._event_specs: Dict[str, Dict[str, Any]] = {}
        self._rpc_specs: Dict[str, Dict[str, Any]] = {}

        self._redis: Optional[redis.Redis] = None
        self._pubsub: Optional[redis.client.PubSub] = None
        self._running = threading.Event()
        self._consumer_name: str = f"consumer-{threading.get_ident()}"

        self._pubsub_thread: Optional[threading.Thread] = None
        self._executor: Optional[threading.ThreadPoolExecutor] = None

        self._on_start_hooks: List[Callable] = []
        self._on_stop_hooks: List[Callable] = []

    def _ensure_redis(self):
        if self._redis is None:
            self._redis = _get_redis(self.redis_config)

    def _ensure_group(self, stream_key: str, start_id: str = "0", reset_last_id: bool = False):
        try:
            self._redis.xgroup_create(stream_key, self.group_name, id=start_id, mkstream=True)
        except redis.exceptions.ResponseError as e:
            if "BUSYGROUP" not in str(e):
                raise
            if reset_last_id:
                self._redis.xgroup_setid(stream_key, self.group_name, start_id)

    @property
    def redis_config_display(self) -> dict:
        config = self.redis_config or DEFAULT_REDIS_CONFIG
        return {k: v for k, v in config.items()}

    def _ensure_model(self, model: type[BaseModel], label: str) -> type[BaseModel]:
        if model is None:
            raise EventSchemaError(f"{label} model required")
        try:
            if not issubclass(model, BaseModel):
                raise EventSchemaError(f"{label} model must inherit BaseModel")
        except TypeError as exc:
            raise EventSchemaError(f"{label} model must inherit BaseModel") from exc
        return model

    def _normalize_payload(self, data: Any) -> Any:
        if isinstance(data, BaseModel):
            return data.model_dump()
        return data

    def _coerce_model(self, model: type[BaseModel], data: Any) -> Any:
        if model is None:
            return data
        if isinstance(data, model):
            return data
        if isinstance(data, BaseModel):
            data = data.model_dump()
        return model.model_validate(data)

    def _validate_model(self, model: type[BaseModel], data: Any) -> None:
        if model is None:
            return
        try:
            self._coerce_model(model, data)
        except ValidationError as exc:
            raise EventSchemaError(str(exc)) from exc

    def _validate_event_payload(self, event_type: str, data: Any) -> None:
        spec = self._event_specs.get(event_type)
        if not spec:
            return
        model = spec.get("model")
        self._validate_model(model, data)

    def _coerce_event_payload(self, event_type: str, data: Any) -> Any:
        spec = self._event_specs.get(event_type)
        if not spec:
            return data
        model = spec.get("model")
        return self._coerce_model(model, data)

    def _validate_rpc_request(self, event_type: str, data: Any) -> None:
        spec = self._rpc_specs.get(event_type)
        if not spec:
            return
        model = spec.get("request_model")
        self._validate_model(model, data)

    def _coerce_rpc_request(self, event_type: str, data: Any) -> Any:
        spec = self._rpc_specs.get(event_type)
        if not spec:
            return data
        model = spec.get("request_model")
        return self._coerce_model(model, data)

    def _validate_rpc_response(self, event_type: str, data: Any) -> None:
        spec = self._rpc_specs.get(event_type)
        if not spec:
            return
        model = spec.get("response_model")
        self._validate_model(model, data)

    def subscribe(self, event_type: str, model: type[BaseModel]):
        model = self._ensure_model(model, "event")
        existing = self._event_specs.get(event_type)
        if existing and existing.get("model") is not model:
            raise EventSchemaError(f"event model already registered for {event_type}")
        self._event_specs[event_type] = {"model": model}

        def decorator(func: Callable) -> Callable:
            if event_type not in self.subscribers:
                self.subscribers[event_type] = []
            self.subscribers[event_type].append(func)
            return func

        return decorator

    def rpc(self, event_type: str, request_model: type[BaseModel], response_model: type[BaseModel]):
        request_model = self._ensure_model(request_model, "request")
        response_model = self._ensure_model(response_model, "response")
        existing = self._rpc_specs.get(event_type)
        if existing:
            if existing.get("request_model") is not request_model or existing.get("response_model") is not response_model:
                raise EventSchemaError(f"rpc model already registered for {event_type}")
        self._rpc_specs[event_type] = {"request_model": request_model, "response_model": response_model}

        def decorator(func: Callable) -> Callable:
            self.rpc_handlers[event_type] = func
            return func

        return decorator

    def on_start(self, func: Callable) -> Callable:
        self._on_start_hooks.append(func)
        return func

    def on_stop(self, func: Callable) -> Callable:
        self._on_stop_hooks.append(func)
        return func

    def publish(self, event_type: str, data: Any) -> None:
        self._validate_event_payload(event_type, data)
        data = self._normalize_payload(data)
        if self._redis:
            publish_data = {
                "event_type": event_type,
                "data": data,
                "timestamp": time.time()
            }
            channel_key = _channel_key(event_type)
            self._redis.publish(channel_key, serialize_data(publish_data, self.serialization))

    def _process_rpc(self, event_type: str, data: Any) -> Dict[str, Any]:
        try:
            self._validate_rpc_request(event_type, data)
        except EventSchemaError as e:
            return {"error": str(e)}

        if event_type not in self.rpc_handlers:
            return {"error": f"no handler for {event_type}"}

        try:
            handler = self.rpc_handlers[event_type]
            request = self._coerce_rpc_request(event_type, data)
            result = handler(request)
            self._validate_rpc_response(event_type, result)
            return {"data": self._normalize_payload(result)}
        except Exception as e:
            return {"error": str(e)}

    def _process_event(self, event_type: str, data: Any) -> None:
        if event_type not in self.subscribers:
            return
        try:
            self._validate_event_payload(event_type, data)
        except EventSchemaError:
            return

        coerced_data = self._coerce_event_payload(event_type, data)
        for handler in self.subscribers[event_type]:
            try:
                handler(coerced_data)
            except Exception as e:
                print(f"Event handler error: {e}")

    def _process_message(self, event_type: str, publish_data: dict) -> None:
        need_response = publish_data.get("need_response", False)
        request_id = publish_data.get("request_id")
        reply_to = publish_data.get("reply_to")
        data = publish_data.get("data")

        if need_response:
            try:
                self._validate_rpc_request(event_type, data)
            except EventSchemaError as e:
                if reply_to:
                    self._redis.rpush(
                        reply_to,
                        serialize_data({"request_id": request_id, "error": str(e)}, self.serialization)
                    )
                    self._redis.expire(reply_to, 60)
                return

            timestamp = publish_data.get("timestamp")
            timeout = publish_data.get("timeout")
            if timestamp and timeout:
                if time.time() - timestamp > timeout:
                    print(f"RPC request {event_type} (ID: {request_id}) timeout, discarded")
                    return

            if event_type in self.rpc_handlers:
                try:
                    handler = self.rpc_handlers[event_type]
                    result = handler(self._coerce_rpc_request(event_type, data))
                    self._validate_rpc_response(event_type, result)
                    if reply_to:
                        normalized = self._normalize_payload(result)
                        self._redis.rpush(
                            reply_to,
                            serialize_data({"request_id": request_id, "data": normalized}, self.serialization)
                        )
                        self._redis.expire(reply_to, 60)
                except Exception as e:
                    if reply_to:
                        self._redis.rpush(
                            reply_to,
                            serialize_data({"request_id": request_id, "error": str(e)}, self.serialization)
                        )
                        self._redis.expire(reply_to, 60)
        else:
            self._process_event(event_type, data)

    def _pubsub_listen_loop(self):
        self._ensure_redis()
        channel_keys = [_channel_key(event_type) for event_type in self.subscribers.keys()]
        if not channel_keys:
            return

        pubsub = self._redis.pubsub(ignore_subscribe_messages=True)
        pubsub.subscribe(*channel_keys)

        while self._running.is_set():
            try:
                message = pubsub.get_message(timeout=0.01)
                if message and message.get("type") == "message":
                    channel = message.get("channel")
                    payload = message.get("data")
                    event_type = _event_type_from_channel(channel)
                    if payload:
                        try:
                            publish_data = deserialize_data(payload, self.serialization)
                            self._process_message(event_type, publish_data)
                        except Exception as e:
                            print(f"PubSub message error: {e}")
            except Exception as e:
                if self._running.is_set():
                    print(f"PubSub loop error: {e}")

        pubsub.unsubscribe()
        pubsub.close()

    def _stream_process_loop(self):
        self._ensure_redis()
        stream_keys = [_stream_key(event_type) for event_type in self.rpc_handlers.keys()]
        if not stream_keys:
            return

        for stream_key in stream_keys:
            self._ensure_group(stream_key, start_id="$", reset_last_id=True)

        while self._running.is_set():
            streams = {key: ">" for key in stream_keys}
            try:
                messages = self._redis.xreadgroup(
                    self.group_name,
                    self._consumer_name,
                    streams,
                    count=10,
                    block=1
                )
                if not messages:
                    continue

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
                                publish_data = deserialize_data(payload, self.serialization)
                                self._process_message(event_type, publish_data)
                            except Exception as e:
                                print(f"Stream message error: {e}")

                        self._redis.xack(stream_name, self.group_name, message_id)
                        self._redis.xdel(stream_name, message_id)
            except redis.exceptions.ResponseError as e:
                if "NOGROUP" in str(e):
                    for stream_key in stream_keys:
                        self._ensure_group(stream_key, start_id="$", reset_last_id=True)
            except Exception as e:
                if self._running.is_set():
                    print(f"Stream read error: {e}")

    def _cleanup(self):
        if self._pubsub:
            try:
                self._pubsub.unsubscribe()
                self._pubsub.close()
            except Exception:
                pass
            self._pubsub = None

    def stop(self):
        self._running.clear()
        if self._executor:
            self._executor.shutdown(wait=False)

    def run(self):
        self._running.set()
        self._ensure_redis()

        print(f"[EventServer] 启动中...")
        print(f"[EventServer] Redis: {self.redis_config.get('host', '127.0.0.1')}:{self.redis_config.get('port', 6380)}")
        print(f"[EventServer] RPC handlers: {list(self.rpc_handlers.keys())}")
        print(f"[EventServer] Subscribers: {list(self.subscribers.keys())}")

        for hook in self._on_start_hooks:
            try:
                hook()
            except Exception as e:
                print(f"on_start hook error: {e}")

        has_pubsub = bool(self.subscribers)
        has_stream = bool(self.rpc_handlers)

        if has_pubsub and has_stream:
            self._pubsub_thread = threading.Thread(target=self._pubsub_listen_loop, daemon=True)
            self._pubsub_thread.start()
            self._stream_process_loop()
        elif has_pubsub:
            self._pubsub_listen_loop()
        elif has_stream:
            self._stream_process_loop()
        else:
            print("无订阅者或RPC处理器，监听未启动")

        for hook in self._on_stop_hooks:
            try:
                hook()
            except Exception as e:
                print(f"on_stop hook error: {e}")

        self._cleanup()
        print("[EventServer] 已停止")


class EventClient:
    def __init__(
        self,
        redis_config: dict = None,
        serialization: str = DEFAULT_SERIALIZATION,
    ):
        self.redis_config = redis_config or DEFAULT_REDIS_CONFIG
        self.serialization = serialization

        self._redis: Optional[redis.Redis] = None
        self._pubsub: Optional[redis.client.PubSub] = None
        self._lock = threading.Lock()
        self._running = threading.Event()
        self._running.set()

    def _ensure_redis(self):
        if self._redis is None:
            self._redis = _get_redis(self.redis_config)

    def publish(self, event_type: str, data: Any) -> None:
        self._ensure_redis()
        publish_data = {
            "event_type": event_type,
            "data": data,
            "need_response": False,
            "timestamp": time.time()
        }
        channel_key = _channel_key(event_type)
        self._redis.publish(channel_key, serialize_data(publish_data, self.serialization))

    def call(self, event_type: str, data: Any, timeout: float = 10.0) -> Any:
        self._ensure_redis()

        request_id = str(uuid.uuid4())
        response_key = f"event:response:{request_id}"

        publish_data = {
            "event_type": event_type,
            "data": data,
            "need_response": True,
            "request_id": request_id,
            "reply_to": response_key,
            "timestamp": time.time(),
            "timeout": timeout
        }

        stream_key = _stream_key(event_type)
        self._redis.xadd(stream_key, {"payload": serialize_data(publish_data, self.serialization)})

        blpop_timeout = int(timeout) if timeout >= 1 else 1

        try:
            result_tuple = self._redis.blpop(response_key, timeout=blpop_timeout)
        except redis.exceptions.TimeoutError:
            result_tuple = None

        if not result_tuple:
            self._redis.delete(response_key)
            raise TimeoutError(f"RPC调用 {event_type} 超时（{timeout}s）")

        _, payload = result_tuple
        self._redis.delete(response_key)

        result_data = deserialize_data(payload, self.serialization)

        if isinstance(result_data, dict) and "error" in result_data and result_data["error"]:
            raise RuntimeError(f"RPC Remote Error: {result_data['error']}")

        return result_data.get("data")

    def subscribe(self, event_type: str, callback: Callable[[Any], None]) -> None:
        def _listen():
            pub = self._redis.pubsub(ignore_subscribe_messages=True)
            channel_key = _channel_key(event_type)
            pub.subscribe(channel_key)

            try:
                while self._running.is_set():
                    try:
                        message = pub.get_message(timeout=0.1)
                        if message and message.get("type") == "message":
                            payload = message.get("data")
                            if payload:
                                try:
                                    publish_data = deserialize_data(payload, self.serialization)
                                    event_type_msg = publish_data.get("event_type")
                                    data = publish_data.get("data")
                                    if event_type_msg == event_type:
                                        callback(data)
                                except Exception as e:
                                    print(f"Subscribe message error: {e}")
                    except Exception as e:
                        if self._running.is_set():
                            print(f"Subscribe error: {e}")
            finally:
                pub.unsubscribe()
                pub.close()

        thread = threading.Thread(target=_listen, daemon=True)
        thread.start()

    def close(self):
        self._running.clear()
        if self._pubsub:
            try:
                self._pubsub.unsubscribe()
                self._pubsub.close()
            except Exception:
                pass
            self._pubsub = None
