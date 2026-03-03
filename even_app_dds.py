import os
import struct
import threading
import time
import uuid
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional

from pydantic import BaseModel, ValidationError

try:
    import msgpack
    import msgpack_numpy as m
    m.patch()
    HAS_MSGPACK = True
except ImportError:
    HAS_MSGPACK = False

try:
    from cyclonedds.domain import DomainParticipant
    from cyclonedds.pub import Publisher, DataWriter
    from cyclonedds.sub import Subscriber, DataReader
    from cyclonedds.topic import Topic
    from cyclonedds.idl import IdlStruct, types
    from cyclonedds.qos import Qos, Policy
    HAS_CYCLONEDDS = True
except Exception:
    HAS_CYCLONEDDS = False

try:
    from multiprocessing import shared_memory
    HAS_SHM = True
except Exception:
    HAS_SHM = False

SERIALIZATION_MSGPACK = "msgpack"
SERIALIZATION_PICKLE = "pickle"
DEFAULT_SERIALIZATION = SERIALIZATION_MSGPACK if HAS_MSGPACK else SERIALIZATION_PICKLE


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


class EventSchemaError(ValueError):
    pass


if HAS_CYCLONEDDS:
    @dataclass
    class DdsEnvelope(IdlStruct, typename="DdsEnvelope"):
        event_type: str
        payload: types.sequence(types.uint8)
        need_response: bool
        request_id: str
        reply_to: str
        timestamp: types.float64


class _DdsBase:
    def __init__(self, serialization: str = DEFAULT_SERIALIZATION, skip_validation: bool = False):
        self.serialization = serialization
        self.skip_validation = skip_validation
        self._event_specs: Dict[str, Dict[str, Any]] = {}
        self._rpc_specs: Dict[str, Dict[str, Any]] = {}

    @staticmethod
    def _safe_topic_name(name: str) -> str:
        safe = "".join(ch if (ch.isalnum() or ch == "_") else "_" for ch in name)
        if not safe or safe[0].isdigit():
            safe = f"t_{safe}"
        return safe

    @staticmethod
    def _event_qos() -> "Qos":
        return Qos(
            Policy.Reliability.BestEffort,
            Policy.History.KeepLast(1),
            Policy.ResourceLimits(max_samples=1, max_instances=1, max_samples_per_instance=1),
            Policy.Durability.Volatile,
            Policy.DataRepresentation(use_xcdrv2_representation=True),
        )

    @staticmethod
    def _encode_payload(payload: bytes) -> List[int]:
        if not payload:
            return []
        if isinstance(payload, (bytes, bytearray, memoryview)):
            return bytes(payload)
        if isinstance(payload, list):
            return payload
        return list(payload)

    @staticmethod
    def _decode_payload(payload: Any) -> bytes:
        if not payload:
            return b""
        if isinstance(payload, (bytes, bytearray)):
            return bytes(payload)
        return bytes(payload)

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
        if self.skip_validation:
            try:
                if isinstance(data, dict):
                    return model.model_construct(**data)
            except Exception:
                return data
            return data
        return model.model_validate(data)

    def _validate_model(self, model: type[BaseModel], data: Any) -> None:
        if model is None:
            return
        if isinstance(data, model):
            return
        try:
            model.model_validate(data)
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
        spec = self._event_specs.get(topic)
        if not spec:
            return
        model = spec.get("model")
        self._validate_model(model, data)


if HAS_CYCLONEDDS:
    class EventServer(_DdsBase):
        def __init__(
            self,
            domain_id: int = 0,
            namespace: str = "q_event",
            serialization: str = DEFAULT_SERIALIZATION,
            poll_timeout_ms: int = 10,
            skip_validation: bool = False,
        ):
            super().__init__(serialization=serialization, skip_validation=skip_validation)
            self.domain_id = domain_id
            self.namespace = namespace
            self.poll_timeout_ms = poll_timeout_ms

            self.rpc_handlers: Dict[str, Callable] = {}
            self.listen_handlers: Dict[str, List[Callable]] = {}
            self.raw_listen_handlers: Dict[str, List[Callable]] = {}
            self.shm_listen_handlers: Dict[str, List[tuple[Callable, bool, bool]]] = {}

            self._participant: Optional[DomainParticipant] = None
            self._publisher: Optional[Publisher] = None
            self._subscriber: Optional[Subscriber] = None
            self._event_reader: Optional[DataReader] = None
            self._rpc_reader: Optional[DataReader] = None
            self._response_writers: Dict[str, DataWriter] = {}

            self._running = threading.Event()
            self._on_start_hooks: List[Callable] = []
            self._on_stop_hooks: List[Callable] = []

        @property
        def endpoint(self) -> str:
            return f"dds://{self.namespace}:{self.domain_id}"

        def _event_topic_name(self) -> str:
            base = self._safe_topic_name(self.namespace)
            return f"{base}_event"

        def _rpc_topic_name(self) -> str:
            base = self._safe_topic_name(self.namespace)
            return f"{base}_rpc"

        def _init_dds(self) -> None:
            if self._participant is not None:
                return
            self._participant = DomainParticipant(self.domain_id)
            self._publisher = Publisher(self._participant)
            self._subscriber = Subscriber(self._participant)
            event_topic = Topic(self._participant, self._event_topic_name(), DdsEnvelope)
            rpc_topic = Topic(self._participant, self._rpc_topic_name(), DdsEnvelope)
            self._event_reader = DataReader(self._subscriber, event_topic, self._event_qos())
            self._rpc_reader = DataReader(self._subscriber, rpc_topic)

        def _get_response_writer(self, reply_to: str) -> DataWriter:
            writer = self._response_writers.get(reply_to)
            if writer is None:
                topic = Topic(self._participant, reply_to, DdsEnvelope)
                writer = DataWriter(self._publisher, topic)
                self._response_writers[reply_to] = writer
            return writer

        def on_start(self, func: Callable) -> Callable:
            self._on_start_hooks.append(func)
            return func

        def on_stop(self, func: Callable) -> Callable:
            self._on_stop_hooks.append(func)
            return func

        def listen(self, topic: str, model: type[BaseModel]):
            model = self._ensure_model(model, "event")
            existing = self._event_specs.get(topic)
            if existing and existing.get("model") is not model:
                raise EventSchemaError(f"event model already registered for {topic}")
            self._event_specs[topic] = {"model": model}

            def decorator(func: Callable) -> Callable:
                if topic not in self.listen_handlers:
                    self.listen_handlers[topic] = []
                self.listen_handlers[topic].append(func)
                return func

            return decorator

        def listen_dds(self, topic: str, model: type[BaseModel]):
            return self.listen(topic, model)

        def listen_raw(self, topic: str):
            def decorator(func: Callable) -> Callable:
                if topic not in self.raw_listen_handlers:
                    self.raw_listen_handlers[topic] = []
                self.raw_listen_handlers[topic].append(func)
                return func

            return decorator

        def listen_shm(self, topic: str, unlink: bool = True, copy: bool = True):
            if not HAS_SHM:
                raise RuntimeError("shared_memory not available")

            def decorator(func: Callable) -> Callable:
                if topic not in self.shm_listen_handlers:
                    self.shm_listen_handlers[topic] = []
                self.shm_listen_handlers[topic].append((func, unlink, copy))
                return func

            return decorator

        def rpc(self, topic: str, request_model: type[BaseModel], response_model: type[BaseModel]):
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

        def _process_rpc(self, topic: str, data: Any) -> Any:
            self._validate_rpc_request(topic, data)
            handler = self.rpc_handlers.get(topic)
            if not handler:
                return {"error": f"no rpc handler for {topic}"}
            request_model = self._rpc_specs.get(topic, {}).get("request_model")
            request = self._coerce_model(request_model, data)
            result = handler(request)
            result = self._normalize_payload(result)
            self._validate_rpc_response(topic, result)
            return result

        def _process_listen(self, topic: str, data: Any) -> None:
            self._validate_listen_payload(topic, data)
            handlers = self.listen_handlers.get(topic, [])
            model = self._event_specs.get(topic, {}).get("model")
            payload = self._coerce_model(model, data)
            for handler in handlers:
                handler(payload)

        def _handle_event_message(self, msg: DdsEnvelope) -> None:
            if not msg or not msg.event_type:
                return
            payload_bytes = self._decode_payload(msg.payload)
            shm_handlers = self.shm_listen_handlers.get(msg.event_type)
            if shm_handlers:
                if len(payload_bytes) < 18:
                    return
                magic = payload_bytes[:4]
                if magic == b"SHM2":
                    if len(payload_bytes) < 20:
                        return
                    _, ts, size, name_len, meta_len = struct.unpack("!4sdIHH", payload_bytes[:20])
                    meta_start = 20 + name_len
                    meta_end = meta_start + meta_len
                    if len(payload_bytes) < meta_end:
                        return
                    name = payload_bytes[20:20 + name_len].decode("utf-8")
                    meta_bytes = payload_bytes[meta_start:meta_end]
                elif magic == b"SHM1":
                    _, ts, size, name_len = struct.unpack("!4sdIH", payload_bytes[:18])
                    name = payload_bytes[18:18 + name_len].decode("utf-8")
                    meta_bytes = None
                else:
                    return
                try:
                    shm = shared_memory.SharedMemory(name=name)
                except FileNotFoundError:
                    return
                payload = None
                if meta_bytes:
                    try:
                        decoded = deserialize_data(meta_bytes, self.serialization)
                    except Exception:
                        decoded = None
                    if isinstance(decoded, dict):
                        payload = decoded
                needs_copy = any(copy for _, _, copy in shm_handlers)
                data_bytes = None
                data_view = None
                if payload is None and needs_copy:
                    try:
                        data_bytes = bytes(shm.buf[:size])
                    except Exception:
                        data_bytes = None
                    if data_bytes is not None:
                        decoded = None
                        try:
                            decoded = deserialize_data(data_bytes, self.serialization)
                        except Exception:
                            decoded = None
                        if isinstance(decoded, dict):
                            payload = decoded
                if payload is None:
                    payload = {}
                if "timestamp" not in payload:
                    payload["timestamp"] = ts
                payload["size"] = size
                payload["name"] = name
                unlink_after = any(unlink for _, unlink, _ in shm_handlers)
                try:
                    for handler, _, copy in shm_handlers:
                        if copy:
                            if data_bytes is None:
                                data_bytes = bytes(shm.buf[:size])
                            payload["data"] = data_bytes
                        else:
                            if data_view is None:
                                data_view = shm.buf[:size]
                            payload["data"] = data_view
                        handler(payload)
                finally:
                    payload["data"] = None
                    data_view = None
                    try:
                        shm.close()
                    except BufferError:
                        return
                if unlink_after:
                    try:
                        shm.unlink()
                    except FileNotFoundError:
                        pass
                return
            raw_handlers = self.raw_listen_handlers.get(msg.event_type)
            if raw_handlers:
                for handler in raw_handlers:
                    handler(payload_bytes)
                return
            data = deserialize_data(payload_bytes, self.serialization)
            self._process_listen(msg.event_type, data)

        def _handle_rpc_message(self, msg: DdsEnvelope) -> None:
            if not msg or not msg.event_type:
                return
            payload_bytes = self._decode_payload(msg.payload)
            data = deserialize_data(payload_bytes, self.serialization)
            if not msg.need_response:
                return
            result = self._process_rpc(msg.event_type, data)
            response_payload = serialize_data(result, self.serialization)
            response_msg = DdsEnvelope(
                event_type=msg.event_type,
                payload=self._encode_payload(response_payload),
                need_response=False,
                request_id=msg.request_id or "",
                reply_to="",
                timestamp=time.time(),
            )
            if msg.reply_to:
                writer = self._get_response_writer(msg.reply_to)
                writer.write(response_msg)

        def stop(self) -> None:
            self._running.clear()

        def run(self) -> None:
            self._running.set()
            self._init_dds()
            for hook in self._on_start_hooks:
                try:
                    hook()
                except Exception:
                    pass

            while self._running.is_set():
                had_activity = False
                if self._event_reader:
                    try:
                        samples = self._event_reader.take()
                        if samples:
                            had_activity = True
                        for msg in samples:
                            try:
                                self._handle_event_message(msg)
                            except Exception:
                                continue
                    except Exception:
                        pass
                if self._rpc_reader:
                    try:
                        samples = self._rpc_reader.take()
                        if samples:
                            had_activity = True
                        for msg in samples:
                            try:
                                self._handle_rpc_message(msg)
                            except Exception:
                                continue
                    except Exception:
                        pass
                if not had_activity:
                    time.sleep(self.poll_timeout_ms / 1000.0)

            for hook in self._on_stop_hooks:
                try:
                    hook()
                except Exception:
                    pass


    class EventClient(_DdsBase):
        def __init__(
            self,
            domain_id: int = 0,
            namespace: str = "q_event",
            serialization: str = DEFAULT_SERIALIZATION,
            skip_validation: bool = False,
            client_id: Optional[str] = None,
        ):
            super().__init__(serialization=serialization, skip_validation=skip_validation)
            self.domain_id = domain_id
            self.namespace = namespace
            self.client_id = client_id or str(uuid.uuid4())

            self._participant: Optional[DomainParticipant] = None
            self._publisher: Optional[Publisher] = None
            self._subscriber: Optional[Subscriber] = None
            self._event_writer: Optional[DataWriter] = None
            self._rpc_writer: Optional[DataWriter] = None
            self._response_reader: Optional[DataReader] = None
            self._response_cache: Dict[str, Any] = {}
            self._lock = threading.Lock()

            self._init_dds()

        @property
        def endpoint(self) -> str:
            return f"dds://{self.namespace}:{self.domain_id}:{self.client_id}"

        def _event_topic_name(self) -> str:
            base = self._safe_topic_name(self.namespace)
            return f"{base}_event"

        def _rpc_topic_name(self) -> str:
            base = self._safe_topic_name(self.namespace)
            return f"{base}_rpc"

        def _response_topic_name(self) -> str:
            base = self._safe_topic_name(self.namespace)
            client = self._safe_topic_name(self.client_id)
            return f"{base}_rpc_response_{client}"

        def _init_dds(self) -> None:
            if self._participant is not None:
                return
            self._participant = DomainParticipant(self.domain_id)
            self._publisher = Publisher(self._participant)
            self._subscriber = Subscriber(self._participant)
            event_topic = Topic(self._participant, self._event_topic_name(), DdsEnvelope)
            rpc_topic = Topic(self._participant, self._rpc_topic_name(), DdsEnvelope)
            response_topic = Topic(self._participant, self._response_topic_name(), DdsEnvelope)
            self._event_writer = DataWriter(self._publisher, event_topic, self._event_qos())
            self._rpc_writer = DataWriter(self._publisher, rpc_topic)
            self._response_reader = DataReader(self._subscriber, response_topic)

        def send(self, topic: str, data: Any) -> None:
            self._validate_listen_payload(topic, data)
            payload = serialize_data(self._normalize_payload(data), self.serialization)
            msg = DdsEnvelope(
                event_type=topic,
                payload=self._encode_payload(payload),
                need_response=False,
                request_id="",
                reply_to="",
                timestamp=time.time(),
            )
            with self._lock:
                if self._event_writer:
                    self._event_writer.write(msg)

        def send_dds(self, topic: str, data: Any) -> None:
            return self.send(topic, data)

        def send_raw(self, topic: str, payload: bytes, timestamp: Optional[float] = None) -> None:
            msg = DdsEnvelope(
                event_type=topic,
                payload=self._encode_payload(payload),
                need_response=False,
                request_id="",
                reply_to="",
                timestamp=timestamp if timestamp is not None else time.time(),
            )
            with self._lock:
                if self._event_writer:
                    self._event_writer.write(msg)

        def send_shm(self, topic: str, data: Any, timestamp: Optional[float] = None) -> None:
            if not HAS_SHM:
                raise RuntimeError("shared_memory not available")
            ts = timestamp if timestamp is not None else time.time()
            payload_bytes = data
            meta_bytes = None
            normalized = self._normalize_payload(data)
            if isinstance(normalized, dict) and isinstance(normalized.get("data"), (bytes, bytearray, memoryview)):
                payload_bytes = normalized.get("data")
                meta = {k: v for k, v in normalized.items() if k != "data"}
                if meta:
                    meta_bytes = serialize_data(meta, self.serialization)
            elif not isinstance(payload_bytes, (bytes, bytearray, memoryview)):
                payload_bytes = serialize_data(normalized, self.serialization)
            payload_bytes = bytes(payload_bytes)
            name = f"dds_{os.getpid()}_{uuid.uuid4().hex}"
            shm = shared_memory.SharedMemory(create=True, size=len(payload_bytes), name=name)
            try:
                shm.buf[:len(payload_bytes)] = payload_bytes
                name_bytes = name.encode("utf-8")
                if meta_bytes:
                    header = struct.pack(
                        "!4sdIHH",
                        b"SHM2",
                        ts,
                        len(payload_bytes),
                        len(name_bytes),
                        len(meta_bytes),
                    )
                    payload = header + name_bytes + meta_bytes
                else:
                    header = struct.pack("!4sdIH", b"SHM1", ts, len(payload_bytes), len(name_bytes))
                    payload = header + name_bytes
                self.send_raw(topic, payload, timestamp=ts)
            finally:
                shm.close()

        def call(self, topic: str, data: Any, timeout: float = 10.0) -> Any:
            self._validate_rpc_request(topic, data)
            payload = serialize_data(self._normalize_payload(data), self.serialization)
            request_id = str(uuid.uuid4())
            msg = DdsEnvelope(
                event_type=topic,
                payload=self._encode_payload(payload),
                need_response=True,
                request_id=request_id,
                reply_to=self._response_topic_name(),
                timestamp=time.time(),
            )
            with self._lock:
                if self._rpc_writer:
                    self._rpc_writer.write(msg)
            if request_id in self._response_cache:
                return self._response_cache.pop(request_id)

            deadline = time.time() + max(timeout, 0.01)
            while time.time() < deadline:
                if self._response_reader:
                    try:
                        samples = self._response_reader.take()
                    except Exception:
                        samples = []
                    for resp in samples:
                        if not resp:
                            continue
                        if resp.request_id:
                            resp_payload = deserialize_data(
                                self._decode_payload(resp.payload),
                                self.serialization,
                            )
                            if resp.request_id == request_id:
                                if isinstance(resp_payload, dict) and resp_payload.get("error"):
                                    raise RuntimeError(resp_payload.get("error"))
                                self._validate_rpc_response(topic, resp_payload)
                                return resp_payload
                            self._response_cache[resp.request_id] = resp_payload
                time.sleep(0.001)
            raise TimeoutError(f"RPC调用 {topic} 超时（{timeout}s）")

        def close(self) -> None:
            return

else:
    class EventServer:
        def __init__(self, *args, **kwargs):
            raise RuntimeError("CycloneDDS not available")

    class EventClient:
        def __init__(self, *args, **kwargs):
            raise RuntimeError("CycloneDDS not available")
