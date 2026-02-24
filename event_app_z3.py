import os
import tempfile
import pickle
import time
import threading
import uuid
from typing import Any, Callable, Optional, Dict, List, Tuple
from concurrent.futures import ThreadPoolExecutor

import zmq
from pydantic import BaseModel, ValidationError

try:
    import msgpack
    import msgpack_numpy as m
    m.patch()
    HAS_MSGPACK = True
except ImportError:
    HAS_MSGPACK = False


SERIALIZATION_MSGPACK = "msgpack"
SERIALIZATION_PICKLE = "pickle"
SERIALIZATION_RAW = "raw"
DEFAULT_SERIALIZATION = SERIALIZATION_MSGPACK if HAS_MSGPACK else SERIALIZATION_PICKLE


def serialize_data(data: Any, method: str = DEFAULT_SERIALIZATION) -> bytes:
    if method == SERIALIZATION_RAW:
        if isinstance(data, bytes):
            return data
        return pickle.dumps(data)
    if method == SERIALIZATION_MSGPACK and HAS_MSGPACK:
        return msgpack.packb(data, use_bin_type=True)
    return pickle.dumps(data)


def deserialize_data(data_bytes: bytes, method: str = DEFAULT_SERIALIZATION) -> Any:
    if method == SERIALIZATION_RAW:
        try:
            return msgpack.unpackb(data_bytes, raw=False)
        except Exception:
            return pickle.loads(data_bytes)
    if method == SERIALIZATION_MSGPACK and HAS_MSGPACK:
        return msgpack.unpackb(data_bytes, raw=False)
    return pickle.loads(data_bytes)


def _is_local_address(host: str) -> bool:
    return host in ("127.0.0.1", "localhost", "::1")


def _supports_ipc() -> bool:
    return os.name != "nt"


def _ipc_endpoint(name: str) -> str:
    if not _supports_ipc():
        return None
    path = os.path.join(tempfile.gettempdir(), name)
    return f"ipc://{path.replace(os.sep, '/')}"


def _cleanup_ipc(endpoint: str):
    if not endpoint.startswith("ipc://"):
        return
    path = endpoint[6:]
    try:
        if os.path.exists(path):
            os.remove(path)
    except OSError:
        pass


def parse_url(url: str) -> Tuple[Optional[str], str]:
    """
    Parse URL: [target]/topic or topic
    
    Returns: (target, topic)
    
    Examples:
        "127.0.0.1:5558/user.create"   -> ("127.0.0.1:5558", "user.create")
        "192.168.1.100:5558/user.get"  -> ("192.168.1.100:5558", "user.get")
        "/user.created"                -> (None, "user.created")
        "video.frame"                  -> (None, "video.frame")
    """
    if url.startswith("/"):
        return None, url[1:]
    
    idx = url.find("/")
    if idx == -1:
        return None, url
    
    target = url[:idx]
    topic = url[idx + 1:]
    
    if target.startswith("tcp://"):
        target = target[6:]
    
    return target, topic


def target_to_endpoint(target: str, default_port: int = 5558) -> str:
    """
    Convert target to ZeroMQ endpoint.
    
    Examples:
        "127.0.0.1:5558"      -> ipc:///tmp/event_5558.sock (Unix) or tcp://127.0.0.1:5558 (Windows)
        "192.168.1.100:5558"  -> tcp://192.168.1.100:5558
    """
    if ":" in target:
        host, port = target.rsplit(":", 1)
        if _is_local_address(host) and _supports_ipc():
            return _ipc_endpoint(f"event_{port}.sock")
        return f"tcp://{target}"
    
    if _is_local_address(target) and _supports_ipc():
        return _ipc_endpoint(f"event_{default_port}.sock")
    
    return f"tcp://{target}:{default_port}"


class EventSchemaError(ValueError):
    pass


class EventServer:
    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 5558,
        workers: int = 4,
        serialization: str = DEFAULT_SERIALIZATION,
        poll_timeout_ms: int = 10,
        skip_validation: bool = False,
        tcp_send_buffer: int = 1024 * 1024 * 4,
        tcp_recv_buffer: int = 1024 * 1024 * 4,
        sndhwm: int = 1000,
        rcvhwm: int = 1000,
    ):
        self.host = host
        self.port = port
        self.workers = workers
        self.serialization = serialization
        self.poll_timeout_ms = poll_timeout_ms
        self.skip_validation = skip_validation
        self.tcp_send_buffer = tcp_send_buffer
        self.tcp_recv_buffer = tcp_recv_buffer
        self.sndhwm = sndhwm
        self.rcvhwm = rcvhwm

        self.rpc_handlers: Dict[str, Callable] = {}
        self.listen_handlers: Dict[str, List[Callable]] = {}
        self._rpc_specs: Dict[str, Dict[str, Any]] = {}
        self._listen_specs: Dict[str, Dict[str, Any]] = {}

        self._context: Optional[zmq.Context] = None
        self._socket: Optional[zmq.Socket] = None
        self._running = threading.Event()
        self._executor: Optional[ThreadPoolExecutor] = None

        self._on_start_hooks: List[Callable] = []
        self._on_stop_hooks: List[Callable] = []

        self._use_ipc = _is_local_address(host) and _supports_ipc()

    @property
    def endpoint(self) -> str:
        if self._use_ipc:
            endpoint = _ipc_endpoint(f"event_{self.port}.sock")
            if endpoint:
                return endpoint
        return f"tcp://{self.host}:{self.port}"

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
        if model is None or self.skip_validation:
            return
        try:
            self._coerce_model(model, data)
        except ValidationError as exc:
            raise EventSchemaError(str(exc)) from exc

    def _validate_rpc_request(self, topic: str, data: Any) -> None:
        if self.skip_validation:
            return
        spec = self._rpc_specs.get(topic)
        if not spec:
            return
        model = spec.get("request_model")
        self._validate_model(model, data)

    def _coerce_rpc_request(self, topic: str, data: Any) -> Any:
        if self.skip_validation:
            return data
        spec = self._rpc_specs.get(topic)
        if not spec:
            return data
        model = spec.get("request_model")
        return self._coerce_model(model, data)

    def _validate_rpc_response(self, topic: str, data: Any) -> None:
        if self.skip_validation:
            return
        spec = self._rpc_specs.get(topic)
        if not spec:
            return
        model = spec.get("response_model")
        self._validate_model(model, data)

    def _validate_listen_payload(self, topic: str, data: Any) -> None:
        if self.skip_validation:
            return
        spec = self._listen_specs.get(topic)
        if not spec:
            return
        model = spec.get("model")
        self._validate_model(model, data)

    def _coerce_listen_payload(self, topic: str, data: Any) -> Any:
        if self.skip_validation:
            return data
        spec = self._listen_specs.get(topic)
        if not spec:
            return data
        model = spec.get("model")
        return self._coerce_model(model, data)

    def rpc(self, topic: str, request_model: type[BaseModel], response_model: type[BaseModel]):
        """
        Register RPC handler (request-response pattern).
        
        @server.rpc("user.create", CreateUserReq, CreateUserResp)
        def create_user(req: CreateUserReq) -> dict:
            return {"id": 1, "name": req.name}
        """
        request_model = self._ensure_model(request_model, "request")
        response_model = self._ensure_model(response_model, "response")
        existing = self._rpc_specs.get(topic)
        if existing:
            if existing.get("request_model") is not request_model or existing.get("response_model") is not response_model:
                raise EventSchemaError(f"rpc model already registered for {topic}")
        self._rpc_specs[topic] = {"request_model": request_model, "response_model": response_model}

        def decorator(func: Callable) -> Callable:
            self.rpc_handlers[topic] = func
            return func

        return decorator

    def listen(self, topic: str, model: type[BaseModel] = None):
        """
        Register listen handler (one-way pattern, high performance).
        
        @server.listen("video.frame", ImageFrame)
        def on_frame(data: ImageFrame):
            process_frame(data)
        """
        if model is not None:
            model = self._ensure_model(model, "event")
            existing = self._listen_specs.get(topic)
            if existing and existing.get("model") is not model:
                raise EventSchemaError(f"listen model already registered for {topic}")
            self._listen_specs[topic] = {"model": model}

        def decorator(func: Callable) -> Callable:
            if topic not in self.listen_handlers:
                self.listen_handlers[topic] = []
            self.listen_handlers[topic].append(func)
            return func

        return decorator

    def on_start(self, func: Callable) -> Callable:
        self._on_start_hooks.append(func)
        return func

    def on_stop(self, func: Callable) -> Callable:
        self._on_stop_hooks.append(func)
        return func

    def _process_rpc(self, topic: str, data: Any) -> Dict[str, Any]:
        try:
            self._validate_rpc_request(topic, data)
        except EventSchemaError as e:
            return {"error": str(e)}

        if topic not in self.rpc_handlers:
            return {"error": f"no handler for {topic}"}

        try:
            handler = self.rpc_handlers[topic]
            request = self._coerce_rpc_request(topic, data)
            result = handler(request)
            self._validate_rpc_response(topic, result)
            return {"data": self._normalize_payload(result)}
        except Exception as e:
            return {"error": str(e)}

    def _process_listen(self, topic: str, data: Any) -> None:
        if topic not in self.listen_handlers:
            return
        try:
            self._validate_listen_payload(topic, data)
        except EventSchemaError:
            return

        coerced_data = self._coerce_listen_payload(topic, data)
        for handler in self.listen_handlers[topic]:
            try:
                handler(coerced_data)
            except Exception as e:
                print(f"Listen handler error: {e}")

    def _handle_request(self, client_id: bytes, payload_bytes: bytes):
        try:
            request = deserialize_data(payload_bytes, self.serialization)
            topic = request.get("topic")
            data = request.get("data")
            need_response = request.get("need_response", True)

            if need_response:
                response = self._process_rpc(topic, data)
                self._socket.send_multipart([
                    client_id,
                    b"",
                    serialize_data(response, self.serialization)
                ], copy=False)
            else:
                self._process_listen(topic, data)
        except Exception as e:
            self._socket.send_multipart([
                client_id,
                b"",
                serialize_data({"error": str(e)}, self.serialization)
            ], copy=False)

    def _init_socket(self):
        self._context = zmq.Context()
        self._context.set(zmq.MAX_SOCKETS, 1024)
        self._executor = ThreadPoolExecutor(max_workers=self.workers)

        _cleanup_ipc(self.endpoint)
        self._socket = self._context.socket(zmq.ROUTER)
        self._socket.linger = 0
        self._socket.setsockopt(zmq.RCVHWM, self.rcvhwm)
        self._socket.setsockopt(zmq.SNDHWM, self.sndhwm)
        self._socket.setsockopt(zmq.RCVBUF, self.tcp_recv_buffer)
        self._socket.setsockopt(zmq.SNDBUF, self.tcp_send_buffer)
        self._socket.setsockopt(zmq.TCP_KEEPALIVE, 1)
        self._socket.bind(self.endpoint)

    def _cleanup_socket(self):
        if self._socket:
            self._socket.close(linger=0)
            self._socket = None
        if self._context:
            self._context.term()
            self._context = None
        if self._executor:
            self._executor.shutdown(wait=False)
            self._executor = None

    def stop(self):
        self._running.clear()

    def run(self):
        self._running.set()
        self._init_socket()

        print(f"[EventServer] Starting...")
        print(f"[EventServer] Host: {self.host}")
        print(f"[EventServer] Port: {self.port}")
        print(f"[EventServer] Endpoint: {self.endpoint}")
        print(f"[EventServer] RPC handlers: {list(self.rpc_handlers.keys())}")
        print(f"[EventServer] Listen handlers: {list(self.listen_handlers.keys())}")
        print(f"[EventServer] Workers: {self.workers}")

        for hook in self._on_start_hooks:
            try:
                hook()
            except Exception as e:
                print(f"on_start hook error: {e}")

        poller = zmq.Poller()
        poller.register(self._socket, zmq.POLLIN)

        try:
            while self._running.is_set():
                events = dict(poller.poll(self.poll_timeout_ms))

                if self._socket in events:
                    try:
                        parts = self._socket.recv_multipart(copy=False)
                        if len(parts) >= 3:
                            client_id = parts[0].bytes
                            payload = parts[2].bytes
                            self._executor.submit(
                                self._handle_request,
                                client_id,
                                payload
                            )
                    except Exception as e:
                        print(f"Receive error: {e}")

        except KeyboardInterrupt:
            print("\n[EventServer] Interrupted")
        finally:
            for hook in self._on_stop_hooks:
                try:
                    hook()
                except Exception as e:
                    print(f"on_stop hook error: {e}")

            self._cleanup_socket()
            print("[EventServer] Stopped")


class EventClient:
    def __init__(
        self,
        community: str = "127.0.0.1",
        serialization: str = DEFAULT_SERIALIZATION,
        skip_validation: bool = False,
        tcp_send_buffer: int = 1024 * 1024 * 4,
        tcp_recv_buffer: int = 1024 * 1024 * 4,
        sndhwm: int = 1000,
        rcvhwm: int = 1000,
    ):
        self.community = community
        self.serialization = serialization
        self.skip_validation = skip_validation
        self.tcp_send_buffer = tcp_send_buffer
        self.tcp_recv_buffer = tcp_recv_buffer
        self.sndhwm = sndhwm
        self.rcvhwm = rcvhwm

        self._context: Optional[zmq.Context] = None
        self._sockets: Dict[str, zmq.Socket] = {}
        self._lock = threading.RLock()
        self._running = threading.Event()
        self._running.set()
        self._client_id: bytes = uuid.uuid4().bytes

    def _get_context(self) -> zmq.Context:
        with self._lock:
            if self._context is None:
                self._context = zmq.Context()
                self._context.set(zmq.MAX_SOCKETS, 1024)
            return self._context

    def _target_to_endpoint(self, target: str) -> str:
        return target_to_endpoint(target, default_port=5558)

    def _get_socket(self, target: str) -> zmq.Socket:
        endpoint = self._target_to_endpoint(target)
        with self._lock:
            if endpoint not in self._sockets:
                ctx = self._get_context()
                sock = ctx.socket(zmq.DEALER)
                sock.linger = 0
                sock.setsockopt(zmq.IDENTITY, self._client_id)
                sock.setsockopt(zmq.SNDHWM, self.sndhwm)
                sock.setsockopt(zmq.RCVHWM, self.rcvhwm)
                sock.setsockopt(zmq.SNDBUF, self.tcp_send_buffer)
                sock.setsockopt(zmq.RCVBUF, self.tcp_recv_buffer)
                sock.setsockopt(zmq.TCP_KEEPALIVE, 1)
                sock.connect(endpoint)
                self._sockets[endpoint] = sock
            return self._sockets[endpoint]

    def call(self, url: str, data: Any, timeout: float = 10.0) -> Any:
        """
        RPC call (request-response pattern).
        
        URL format: [target]/topic
        
        Examples:
            call("127.0.0.1:5558/user.create", {...})     # IPC on Unix, TCP on Windows
            call("192.168.1.100:5558/user.create", {...}) # TCP
        """
        target, topic = parse_url(url)
        if target is None:
            target = self.community

        socket = self._get_socket(target)
        
        payload = serialize_data({
            "topic": topic,
            "data": data,
            "need_response": True,
            "timestamp": time.time(),
            "timeout": timeout
        }, self.serialization)
        socket.send_multipart([b"", payload], copy=False)

        poller = zmq.Poller()
        poller.register(socket, zmq.POLLIN)
        timeout_ms = int(max(timeout, 1) * 1000)
        events = dict(poller.poll(timeout_ms))

        if socket not in events:
            raise TimeoutError(f"RPC call '{topic}' to '{target}' timeout ({timeout}s)")

        parts = socket.recv_multipart(copy=False)
        if len(parts) >= 2:
            response = deserialize_data(parts[-1].bytes, self.serialization)
        else:
            raise RuntimeError("Invalid RPC response format")

        if isinstance(response, dict) and "error" in response and response["error"]:
            raise RuntimeError(f"RPC Remote Error: {response['error']}")

        return response.get("data")

    def send(self, url: str, data: Any):
        """
        Send message (one-way pattern, high performance, no response).
        
        URL format: [target]/topic
        
        Examples:
            send("127.0.0.1:5558/video.frame", {...})     # IPC on Unix, TCP on Windows
            send("192.168.1.100:5558/video.frame", {...}) # TCP
        """
        target, topic = parse_url(url)
        if target is None:
            target = self.community

        socket = self._get_socket(target)
        
        payload = serialize_data({
            "topic": topic,
            "data": data,
            "need_response": False,
            "timestamp": time.time()
        }, self.serialization)
        socket.send_multipart([b"", payload], copy=False)

    def close(self):
        self._running.clear()
        with self._lock:
            for sock in self._sockets.values():
                sock.close(linger=0)
            self._sockets.clear()
            if self._context:
                self._context.term()
                self._context = None
