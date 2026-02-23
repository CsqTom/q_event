import os
import tempfile
import pickle
import uuid
import time
import threading
from typing import Any, Callable, Optional, Dict, List

import zmq
from pydantic import BaseModel, ValidationError

try:
    import msgpack
    import msgpack_numpy as m
    m.patch()
    HAS_MSGPACK = True
except ImportError:
    HAS_MSGPACK = False


def _ipc_endpoint(name: str) -> str:
    path = os.path.join(tempfile.gettempdir(), name)
    return f"ipc://{path.replace(os.sep, '/')}"


def _default_zmq_config() -> Dict[str, str]:
    if os.name == "nt":
        return {
            "event_endpoint": "tcp://127.0.0.1:5555",
            "rpc_endpoint": "tcp://127.0.0.1:5556"
        }
    return {
        "event_endpoint": _ipc_endpoint("event_app_event.sock"),
        "rpc_endpoint": _ipc_endpoint("event_app_rpc.sock")
    }


DEFAULT_ZMQ_CONFIG = _default_zmq_config()


def _cleanup_ipc(endpoint: str):
    if not endpoint.startswith("ipc://"):
        return
    path = endpoint[6:]
    try:
        if os.path.exists(path):
            os.remove(path)
    except OSError:
        pass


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


class EventServer:
    def __init__(
        self,
        zmq_config: dict = None,
        serialization: str = DEFAULT_SERIALIZATION,
        poll_timeout_ms: int = 50,
    ):
        self.zmq_config = zmq_config or DEFAULT_ZMQ_CONFIG
        self.serialization = serialization
        self.poll_timeout_ms = poll_timeout_ms

        self.subscribers: Dict[str, List[Callable]] = {}
        self.rpc_handlers: Dict[str, Callable] = {}
        self._event_specs: Dict[str, Dict[str, Any]] = {}
        self._rpc_specs: Dict[str, Dict[str, Any]] = {}

        self._context: Optional[zmq.Context] = None
        self._pub_socket: Optional[zmq.Socket] = None
        self._rep_socket: Optional[zmq.Socket] = None
        self._running = threading.Event()

        self._on_start_hooks: List[Callable] = []
        self._on_stop_hooks: List[Callable] = []

    @property
    def event_endpoint(self) -> str:
        return self.zmq_config.get("event_endpoint", DEFAULT_ZMQ_CONFIG["event_endpoint"])

    @property
    def rpc_endpoint(self) -> str:
        return self.zmq_config.get("rpc_endpoint", DEFAULT_ZMQ_CONFIG["rpc_endpoint"])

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
        if self._pub_socket:
            payload = serialize_data({
                "event_type": event_type,
                "data": data,
                "timestamp": time.time()
            }, self.serialization)
            self._pub_socket.send(payload)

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

    def _publish_to_subscribers(self, event_type: str, data: Any) -> None:
        if self._pub_socket:
            payload = serialize_data({
                "event_type": event_type,
                "data": data,
                "timestamp": time.time()
            }, self.serialization)
            self._pub_socket.send(payload)

    def _init_sockets(self):
        self._context = zmq.Context()

        _cleanup_ipc(self.event_endpoint)
        self._pub_socket = self._context.socket(zmq.PUB)
        self._pub_socket.linger = 0
        self._pub_socket.bind(self.event_endpoint)

        _cleanup_ipc(self.rpc_endpoint)
        self._rep_socket = self._context.socket(zmq.REP)
        self._rep_socket.linger = 0
        self._rep_socket.bind(self.rpc_endpoint)

    def _cleanup_sockets(self):
        if self._pub_socket:
            self._pub_socket.close(linger=0)
            self._pub_socket = None
        if self._rep_socket:
            self._rep_socket.close(linger=0)
            self._rep_socket = None
        if self._context:
            self._context.term()
            self._context = None

    def stop(self):
        self._running.clear()

    def run(self):
        self._running.set()
        self._init_sockets()

        print(f"[EventServer] 启动中...")
        print(f"[EventServer] Event endpoint: {self.event_endpoint}")
        print(f"[EventServer] RPC endpoint: {self.rpc_endpoint}")
        print(f"[EventServer] RPC handlers: {list(self.rpc_handlers.keys())}")
        print(f"[EventServer] Subscribers: {list(self.subscribers.keys())}")

        for hook in self._on_start_hooks:
            try:
                hook()
            except Exception as e:
                print(f"on_start hook error: {e}")

        poller = zmq.Poller()
        poller.register(self._rep_socket, zmq.POLLIN)

        try:
            while self._running.is_set():
                events = dict(poller.poll(self.poll_timeout_ms))

                if self._rep_socket in events:
                    payload = self._rep_socket.recv()
                    try:
                        request = deserialize_data(payload, self.serialization)
                        event_type = request.get("event_type")
                        data = request.get("data")
                        need_response = request.get("need_response", False)

                        if need_response:
                            response = self._process_rpc(event_type, data)
                            self._rep_socket.send(serialize_data(response, self.serialization))
                        else:
                            self._rep_socket.send(serialize_data({"status": "ok"}, self.serialization))
                            self._process_event(event_type, data)
                            self._publish_to_subscribers(event_type, data)
                    except Exception as e:
                        self._rep_socket.send(serialize_data({"error": str(e)}, self.serialization))

        except KeyboardInterrupt:
            print("\n[EventServer] 收到中断信号")
        finally:
            for hook in self._on_stop_hooks:
                try:
                    hook()
                except Exception as e:
                    print(f"on_stop hook error: {e}")

            self._cleanup_sockets()
            print("[EventServer] 已停止")


class EventClient:
    def __init__(
        self,
        zmq_config: dict = None,
        serialization: str = DEFAULT_SERIALIZATION,
    ):
        self.zmq_config = zmq_config or DEFAULT_ZMQ_CONFIG
        self.serialization = serialization

        self._context: Optional[zmq.Context] = None
        self._req_socket: Optional[zmq.Socket] = None
        self._sub_socket: Optional[zmq.Socket] = None
        self._lock = threading.Lock()
        self._running = threading.Event()
        self._running.set()

    @property
    def event_endpoint(self) -> str:
        return self.zmq_config.get("event_endpoint", DEFAULT_ZMQ_CONFIG["event_endpoint"])

    @property
    def rpc_endpoint(self) -> str:
        return self.zmq_config.get("rpc_endpoint", DEFAULT_ZMQ_CONFIG["rpc_endpoint"])

    def _get_req_socket(self) -> zmq.Socket:
        with self._lock:
            if self._req_socket is None:
                if self._context is None:
                    self._context = zmq.Context()
                self._req_socket = self._context.socket(zmq.REQ)
                self._req_socket.linger = 0
                self._req_socket.connect(self.rpc_endpoint)
            return self._req_socket

    def _get_sub_socket(self) -> zmq.Socket:
        with self._lock:
            if self._sub_socket is None:
                if self._context is None:
                    self._context = zmq.Context()
                self._sub_socket = self._context.socket(zmq.SUB)
                self._sub_socket.linger = 0
                self._sub_socket.connect(self.event_endpoint)
            return self._sub_socket

    def publish(self, event_type: str, data: Any) -> None:
        socket = self._get_req_socket()
        with self._lock:
            payload = serialize_data({
                "event_type": event_type,
                "data": data,
                "need_response": False,
                "timestamp": time.time()
            }, self.serialization)
            socket.send(payload)
            socket.recv()

    def call(self, event_type: str, data: Any, timeout: float = 10.0) -> Any:
        socket = self._get_req_socket()
        with self._lock:
            payload = serialize_data({
                "event_type": event_type,
                "data": data,
                "need_response": True,
                "timestamp": time.time(),
                "timeout": timeout
            }, self.serialization)
            socket.send(payload)

            poller = zmq.Poller()
            poller.register(socket, zmq.POLLIN)
            timeout_ms = int(max(timeout, 1) * 1000)
            events = dict(poller.poll(timeout_ms))

            if socket not in events:
                raise TimeoutError(f"RPC调用 {event_type} 超时（{timeout}s）")

            response = deserialize_data(socket.recv(), self.serialization)

            if isinstance(response, dict) and "error" in response and response["error"]:
                raise RuntimeError(f"RPC Remote Error: {response['error']}")

            return response.get("data")

    def subscribe(self, event_type: str, callback: Callable[[Any], None]) -> None:
        socket = self._get_sub_socket()
        socket.setsockopt_string(zmq.SUBSCRIBE, "")

        def _listen():
            poller = zmq.Poller()
            poller.register(socket, zmq.POLLIN)
            while self._running.is_set():
                try:
                    events = dict(poller.poll(100))
                    if socket in events:
                        payload = socket.recv()
                        message = deserialize_data(payload, self.serialization)
                        if message.get("event_type") == event_type:
                            callback(message.get("data"))
                except zmq.ZMQError:
                    break
                except Exception as e:
                    if self._running.is_set():
                        print(f"Subscribe error: {e}")

        thread = threading.Thread(target=_listen, daemon=True)
        thread.start()

    def close(self):
        self._running.clear()
        with self._lock:
            if self._req_socket:
                self._req_socket.close(linger=0)
                self._req_socket = None
            if self._sub_socket:
                self._sub_socket.close(linger=0)
                self._sub_socket = None
            if self._context:
                self._context.term()
                self._context = None
