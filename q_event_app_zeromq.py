import time
import uuid
import threading
import queue
import json
import base64
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Optional, Dict, List, Union

from pydantic import BaseModel, ValidationError

import q_event
import zmq

DEFAULT_ZMQ_CONFIG = {
    "event_endpoint": "tcp://127.0.0.1:5555",
    "rpc_endpoint": "tcp://127.0.0.1:5556",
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


class EventApp:
    def __init__(
        self,
        zmq_config: dict = None,
        serialization: str = DEFAULT_SERIALIZATION,
        max_workers: int = 4,
    ):
        self.zmq_config = zmq_config or DEFAULT_ZMQ_CONFIG
        self.serialization = serialization
        self.max_workers = max_workers

        self._core = q_event.EventAppZmq(
            zmq_config=zmq_config,
            serialization=serialization,
            max_workers=max_workers,
        )

        self.subscribers: Dict[str, List[Callable]] = {}
        self.rpc_handlers: Dict[str, Callable] = {}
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

        self._zmq_context: Optional[zmq.Context] = None
        self._pub_socket: Optional[zmq.Socket] = None
        self._rep_socket: Optional[zmq.Socket] = None
        self._server_thread: Optional[threading.Thread] = None

    def __getstate__(self):
        state = self.__dict__.copy()
        state['_publish_queue'] = None
        state['_publish_thread'] = None
        state['_handler_local'] = None
        state['_executor'] = None
        state['_on_start_hooks'] = []
        state['_on_stop_hooks'] = []
        state['_on_tick_hooks'] = []
        state['_on_idle_hooks'] = []
        state['_zmq_context'] = None
        state['_pub_socket'] = None
        state['_rep_socket'] = None
        state['_server_thread'] = None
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
        if not hasattr(self, '_zmq_context'):
            self._zmq_context = None
        if not hasattr(self, '_pub_socket'):
            self._pub_socket = None
        if not hasattr(self, '_rep_socket'):
            self._rep_socket = None
        if not hasattr(self, '_server_thread'):
            self._server_thread = None

    def _get_executor(self) -> ThreadPoolExecutor:
        if self._executor is None:
            self._executor = ThreadPoolExecutor(max_workers=self.max_workers)
        return self._executor

    def _in_handler(self) -> bool:
        return getattr(self._handler_local, "active", False)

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
            
            self.rpc_handlers[event_type] = wrapper
            self._core.register_rpc_handler(event_type, wrapper)
            return func

        return decorator

    def on_start(self, func: Callable) -> Callable:
        self._on_start_hooks.append(func)
        return func

    def on_stop(self, func: Callable) -> Callable:
        self._on_stop_hooks.append(func)
        return func

    def on_tick(self, func: Callable) -> Callable:
        self._on_tick_hooks.append(func)
        return func

    def on_idle(self, func: Callable) -> Callable:
        self._on_idle_hooks.append(func)
        return func

    def set_idle_threshold_ms(self, threshold: int) -> None:
        self._idle_threshold_ms = threshold

    def get_idle_threshold_ms(self) -> int:
        return self._idle_threshold_ms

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
        
        data_bytes = serialize_data(data, self.serialization)
        data_b64 = base64.b64encode(data_bytes).decode()
        
        request_id = str(uuid.uuid4())
        
        request = {
            "event_type": event_type,
            "data": data_b64,
            "need_response": True,
            "request_id": request_id,
        }
        
        payload = json.dumps(request).encode()
        
        context = zmq.Context()
        try:
            socket = context.socket(zmq.REQ)
            socket.setsockopt(zmq.LINGER, 0)
            socket.connect(self.rpc_endpoint)
            
            socket.send(payload)
            
            poller = zmq.Poller()
            poller.register(socket, zmq.POLLIN)
            
            timeout_ms = int(timeout * 1000)
            socks = dict(poller.poll(timeout=timeout_ms))
            
            if socks.get(socket) == zmq.POLLIN:
                response_data = socket.recv()
                result = json.loads(response_data)
                
                if result.get("error"):
                    raise Exception(f"RPC Remote Error: {result['error']}")
                
                result_bytes = base64.b64decode(result.get("data", "")) if result.get("data") else b""
                deserialized = deserialize_data(result_bytes, self.serialization)
                self._validate_rpc_response(event_type, deserialized)
                return deserialized
            else:
                raise TimeoutError(f"RPC call timed out after {timeout}s")
        finally:
            socket.close(linger=0)
            context.term()

    @property
    def event_endpoint(self) -> str:
        return self._core.event_endpoint

    @property
    def rpc_endpoint(self) -> str:
        return self._core.rpc_endpoint

    def stop(self):
        self._running.clear()
        if self._executor:
            self._executor.shutdown(wait=False)

    def is_running(self) -> bool:
        return self._running.is_set()

    def _init_server_sockets(self):
        if self._zmq_context is None:
            self._zmq_context = zmq.Context()
        
        if self._pub_socket is None:
            self._pub_socket = self._zmq_context.socket(zmq.PUB)
            self._pub_socket.bind(self.event_endpoint)
        
        if self._rep_socket is None:
            self._rep_socket = self._zmq_context.socket(zmq.REP)
            self._rep_socket.bind(self.rpc_endpoint)

    def _server_loop(self):
        self._init_server_sockets()
        
        for hook in self._on_start_hooks:
            try:
                hook()
            except Exception as e:
                print(f"Hook error: {e}")
        
        poller = zmq.Poller()
        if self._rep_socket:
            poller.register(self._rep_socket, zmq.POLLIN)
        
        last_activity_time = time.time()
        
        while self._running.is_set():
            for hook in self._on_tick_hooks:
                try:
                    hook()
                except Exception as e:
                    print(f"Hook error: {e}")
            
            had_activity = False
            
            socks = dict(poller.poll(timeout=50))
            
            if self._rep_socket and socks.get(self._rep_socket) == zmq.POLLIN:
                try:
                    message = self._rep_socket.recv(flags=zmq.NOBLOCK)
                    had_activity = True
                    
                    try:
                        request = json.loads(message)
                        event_type = request.get("event_type")
                        data_b64 = request.get("data", "")
                        need_response = request.get("need_response", False)
                        
                        data = base64.b64decode(data_b64) if data_b64 else b""
                        deserialized_data = deserialize_data(data, self.serialization)
                        
                        if need_response and event_type in self.rpc_handlers:
                            handler = self.rpc_handlers[event_type]
                            try:
                                result = handler(deserialized_data)
                                result_bytes = serialize_data(result, self.serialization)
                                result_b64 = base64.b64encode(result_bytes).decode()
                                response = json.dumps({"data": result_b64, "error": None})
                            except Exception as e:
                                response = json.dumps({"data": None, "error": str(e)})
                        else:
                            response = json.dumps({"data": None, "error": "No handler found"})
                        
                        self._rep_socket.send(response.encode())
                    except Exception as e:
                        self._rep_socket.send(json.dumps({"data": None, "error": str(e)}).encode())
                        
                except zmq.Again:
                    pass
            
            if not had_activity:
                idle_time_ms = (time.time() - last_activity_time) * 1000
                if idle_time_ms > self._idle_threshold_ms:
                    for hook in self._on_idle_hooks:
                        try:
                            hook()
                        except Exception as e:
                            print(f"Hook error: {e}")
            else:
                last_activity_time = time.time()
        
        for hook in self._on_stop_hooks:
            try:
                hook()
            except Exception as e:
                print(f"Hook error: {e}")
        
        if self._pub_socket:
            self._pub_socket.close(linger=0)
            self._pub_socket = None
        if self._rep_socket:
            self._rep_socket.close(linger=0)
            self._rep_socket = None
        if self._zmq_context:
            self._zmq_context.term()
            self._zmq_context = None

    def run(self, block: bool = True):
        self._running.set()
        
        if block:
            self._server_loop()
        else:
            self._server_thread = threading.Thread(target=self._server_loop, daemon=True)
            self._server_thread.start()
