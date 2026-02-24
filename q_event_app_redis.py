import time
import uuid
import threading
import queue
import multiprocessing
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Optional, Dict, List, Union

import redis
from pydantic import BaseModel, ValidationError

import q_event

DEFAULT_REDIS_CONFIG = {
    "host": "127.0.0.1",
    "port": 6380,
    "db": 0,
    "decode_responses": False
}

SERIALIZATION_MSGPACK = "msgpack"
SERIALIZATION_PICKLE = "pickle"
DEFAULT_SERIALIZATION = SERIALIZATION_PICKLE

try:
    import msgpack
    import msgpack_numpy as m
    m.patch()
    HAS_MSGPACK = True
    DEFAULT_SERIALIZATION = SERIALIZATION_MSGPACK
except ImportError:
    HAS_MSGPACK = False


def serialize_data(data: Any, method: str = DEFAULT_SERIALIZATION) -> bytes:
    if method == SERIALIZATION_MSGPACK and HAS_MSGPACK:
        return msgpack.packb(data, use_bin_type=True)
    import pickle
    return pickle.dumps(data)


def deserialize_data(data_bytes: bytes, method: str = DEFAULT_SERIALIZATION) -> Any:
    if method == SERIALIZATION_MSGPACK and HAS_MSGPACK:
        return msgpack.unpackb(data_bytes, raw=False)
    import pickle
    return pickle.loads(data_bytes)


class EventSchemaError(q_event.EventSchemaError):
    pass


class SyncRedisClient:
    _instance: Optional[redis.Redis] = None

    @classmethod
    def get_instance(cls, redis_config: dict = None) -> redis.Redis:
        if cls._instance is None or not cls._instance.ping():
            cls._instance = redis.Redis(**(redis_config or DEFAULT_REDIS_CONFIG))
        return cls._instance


class EventApp:
    def __init__(
        self,
        redis_config: dict = None,
        group_name: str = "event_app_group",
        serialization: str = DEFAULT_SERIALIZATION,
        max_workers: int = 4,
        batch_size: int = 10,
        block_timeout_ms: int = 50,
    ):
        self.redis_config = redis_config or DEFAULT_REDIS_CONFIG
        self.serialization = serialization
        self.max_workers = max_workers
        self.batch_size = batch_size
        self.block_timeout_ms = block_timeout_ms

        self._core = q_event.EventAppCore(
            redis_config=redis_config,
            group_name=group_name,
            serialization=serialization,
            max_workers=max_workers,
            batch_size=batch_size,
            block_timeout_ms=block_timeout_ms,
        )

        self.subscribers: Dict[str, List[Callable]] = {}
        self.rpc_handlers: Dict[str, Callable] = {}

        self.sync_redis: Optional[redis.Redis] = None
        self.consumer_group = group_name
        self._publish_queue: queue.Queue = queue.Queue(maxsize=1000)
        self._publish_thread: Optional[threading.Thread] = None
        self._handler_local = threading.local()
        self._event_specs: Dict[str, Dict[str, Any]] = {}
        self._rpc_specs: Dict[str, Dict[str, Any]] = {}

        self._executor: Optional[ThreadPoolExecutor] = None
        self._running = threading.Event()
        self._running.set()

        self._on_start_hooks: List[Callable] = []
        self._on_stop_hooks: List[Callable] = []
        self._on_tick_hooks: List[Callable] = []
        self._on_idle_hooks: List[Callable] = []
        self._idle_threshold_ms: int = 100

    def __getstate__(self):
        state = self.__dict__.copy()
        state['sync_redis'] = None
        state['_publish_queue'] = None
        state['_publish_thread'] = None
        state['_handler_local'] = None
        state['_executor'] = None
        state['_on_start_hooks'] = []
        state['_on_stop_hooks'] = []
        state['_on_tick_hooks'] = []
        state['_on_idle_hooks'] = []
        return state

    def __setstate__(self, state):
        self.__dict__.update(state)
        if self.__dict__.get("_publish_queue") is None:
            self._publish_queue = queue.Queue(maxsize=1000)
        self._publish_thread = None
        if self.__dict__.get("_handler_local") is None:
            self._handler_local = threading.local()
        self._running = threading.Event()
        self._running.set()
        if not hasattr(self, '_on_start_hooks'):
            self._on_start_hooks = []
        if not hasattr(self, '_on_stop_hooks'):
            self._on_stop_hooks = []
        if not hasattr(self, '_on_tick_hooks'):
            self._on_tick_hooks = []
        if not hasattr(self, '_on_idle_hooks'):
            self._on_idle_hooks = []
        if not hasattr(self, '_idle_threshold_ms'):
            self._idle_threshold_ms = 100

    def _init_sync_redis(self):
        if self.sync_redis is None:
            self.sync_redis = SyncRedisClient.get_instance(self.redis_config)

    def _get_executor(self) -> ThreadPoolExecutor:
        if self._executor is None:
            self._executor = ThreadPoolExecutor(max_workers=self.max_workers)
        return self._executor

    def _in_handler(self) -> bool:
        return getattr(self._handler_local, "active", False)

    def _stream_key(self, event_type: str) -> str:
        return f"event:{event_type}:stream"

    def _channel_key(self, event_type: str) -> str:
        return f"event:{event_type}:channel"

    def _event_type_from_channel(self, channel: Union[str, bytes]) -> str:
        if isinstance(channel, bytes):
            channel = channel.decode()
        prefix = "event:"
        suffix = ":channel"
        if channel.startswith(prefix) and channel.endswith(suffix):
            return channel[len(prefix):-len(suffix)]
        return channel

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

    def _ensure_group(self, stream_key: str, start_id: str = "0", reset_last_id: bool = False):
        try:
            self.sync_redis.xgroup_create(stream_key, self.consumer_group, id=start_id, mkstream=True)
        except redis.exceptions.ResponseError as e:
            if "BUSYGROUP" not in str(e):
                raise
            if reset_last_id:
                self.sync_redis.xgroup_setid(stream_key, self.consumer_group, start_id)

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
            self._core.register_subscriber(event_type, func)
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
            def wrapper(data: Any) -> Any:
                request = self._coerce_model(request_model, data)
                result = func(request)
                return self._normalize_payload(result)
            
            self.rpc_handlers[event_type] = func
            self._core.register_rpc_handler(event_type, wrapper)
            return func

        return decorator

    def on_start(self, func: Callable) -> Callable:
        self._on_start_hooks.append(func)
        self._core.register_on_start(func)
        return func

    def on_stop(self, func: Callable) -> Callable:
        self._on_stop_hooks.append(func)
        self._core.register_on_stop(func)
        return func

    def on_tick(self, func: Callable) -> Callable:
        self._on_tick_hooks.append(func)
        self._core.register_on_tick(func)
        return func

    def on_idle(self, func: Callable) -> Callable:
        self._on_idle_hooks.append(func)
        self._core.register_on_idle(func)
        return func

    def set_idle_threshold_ms(self, threshold: int) -> None:
        self._idle_threshold_ms = threshold
        self._core.set_idle_threshold_ms(threshold)

    def get_idle_threshold_ms(self) -> int:
        return self._core.get_idle_threshold_ms()

    def publish(self, event_type: str, data: Any) -> None:
        self._validate_event_payload(event_type, data)
        data = self._normalize_payload(data)
        if self._in_handler():
            self._enqueue_publish(event_type, data)
            return
        self._core.publish(event_type, data)

    def _publish_worker(self):
        while True:
            event_type, data = self._publish_queue.get()
            try:
                self.publish(event_type, data)
            finally:
                self._publish_queue.task_done()

    def _ensure_publish_worker(self):
        if self._publish_thread is None or not self._publish_thread.is_alive():
            self._publish_thread = threading.Thread(target=self._publish_worker, daemon=True)
            self._publish_thread.start()

    def _enqueue_publish(self, event_type: str, data: Any) -> None:
        self._ensure_publish_worker()
        try:
            self._publish_queue.put_nowait((event_type, data))
        except queue.Full:
            pass

    def _publish_from_handler(self, result: Any) -> None:
        if result is None:
            return
        if isinstance(result, tuple) and len(result) == 2:
            self._validate_event_payload(result[0], result[1])
            self._enqueue_publish(result[0], self._normalize_payload(result[1]))
            return
        if isinstance(result, dict) and "event_type" in result and "data" in result:
            self._validate_event_payload(result["event_type"], result["data"])
            self._enqueue_publish(result["event_type"], self._normalize_payload(result["data"]))
            return
        if isinstance(result, (list, tuple)):
            for item in result:
                self._publish_from_handler(item)

    def get(self, event_type: str, data: Any, timeout: float = 10.0) -> Any:
        self._validate_rpc_request(event_type, data)
        data = self._normalize_payload(data)
        result = self._core.get(event_type, data, timeout)
        self._validate_rpc_response(event_type, result)
        return result

    def run(self, block: bool = True):
        self._core.run(block)

    def stop(self):
        self._core.stop()

    def is_running(self) -> bool:
        return self._core.is_running()

SyncClient = SyncRedisClient
AsyncClient = SyncRedisClient