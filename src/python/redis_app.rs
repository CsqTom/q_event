use crate::core::EventRouter;
use crate::serialization::{deserialize_data, serialize_data, SerializationMethod};
use crate::transport::redis::RedisConnectionPool;
use pyo3::prelude::*;
use std::sync::Arc;
use parking_lot::RwLock;
use std::time::{Duration, Instant};
use std::collections::HashMap;
use std::thread;

#[pyclass]
pub struct EventAppCore {
    config: crate::python::config::EventAppConfig,
    connection_pool: Arc<RwLock<Option<RedisConnectionPool>>>,
    router: Arc<EventRouter>,
    serialization: SerializationMethod,
    running: Arc<RwLock<bool>>,
    on_start_hooks: Arc<RwLock<Vec<Py<PyAny>>>>,
    on_stop_hooks: Arc<RwLock<Vec<Py<PyAny>>>>,
    on_tick_hooks: Arc<RwLock<Vec<Py<PyAny>>>>,
    on_idle_hooks: Arc<RwLock<Vec<Py<PyAny>>>>,
    idle_threshold_ms: Arc<RwLock<u64>>,
}

#[pymethods]
impl EventAppCore {
    #[new]
    #[pyo3(signature = (redis_config=None, group_name="event_app_group", serialization="msgpack", max_workers=4, batch_size=10, block_timeout_ms=50))]
    fn new(
        redis_config: Option<Bound<'_, pyo3::types::PyDict>>,
        group_name: &str,
        serialization: &str,
        max_workers: usize,
        batch_size: usize,
        block_timeout_ms: usize,
    ) -> PyResult<Self> {
        let config = crate::python::config::EventAppConfig::from_kwargs(
            redis_config.as_ref(),
            Some(group_name),
            Some(serialization),
            Some(max_workers),
            Some(batch_size),
            Some(block_timeout_ms),
        )?;

        let serialization = SerializationMethod::from(serialization);

        Ok(Self {
            config,
            connection_pool: Arc::new(RwLock::new(None)),
            router: Arc::new(EventRouter::new()),
            serialization,
            running: Arc::new(RwLock::new(false)),
            on_start_hooks: Arc::new(RwLock::new(Vec::new())),
            on_stop_hooks: Arc::new(RwLock::new(Vec::new())),
            on_tick_hooks: Arc::new(RwLock::new(Vec::new())),
            on_idle_hooks: Arc::new(RwLock::new(Vec::new())),
            idle_threshold_ms: Arc::new(RwLock::new(100)),
        })
    }

    fn register_subscriber(&self, event_type: &str, callback: Py<PyAny>) {
        self.router.register_subscriber(event_type, callback);
    }

    fn register_rpc_handler(&self, event_type: &str, callback: Py<PyAny>) {
        self.router.register_rpc_handler(event_type, callback);
    }

    fn register_on_start(&self, callback: Py<PyAny>) {
        self.on_start_hooks.write().push(callback);
    }

    fn register_on_stop(&self, callback: Py<PyAny>) {
        self.on_stop_hooks.write().push(callback);
    }

    fn register_on_tick(&self, callback: Py<PyAny>) {
        self.on_tick_hooks.write().push(callback);
    }

    fn register_on_idle(&self, callback: Py<PyAny>) {
        self.on_idle_hooks.write().push(callback);
    }

    fn set_idle_threshold_ms(&self, threshold: u64) {
        *self.idle_threshold_ms.write() = threshold;
    }

    fn get_idle_threshold_ms(&self) -> u64 {
        *self.idle_threshold_ms.read()
    }

    fn clear_hooks(&self) {
        self.on_start_hooks.write().clear();
        self.on_stop_hooks.write().clear();
        self.on_tick_hooks.write().clear();
        self.on_idle_hooks.write().clear();
    }

    fn publish(&self, py: Python, event_type: &str, data: Bound<'_, PyAny>) -> PyResult<()> {
        let serialized = serialize_data(py, &data, self.serialization)?;
        
        let pool = self.get_or_create_connection_pool()?;
        let mut conn = pool.get()
            .map_err(|e| crate::python::errors::ConnectionError::new_err(e.to_string()))?;
        
        let channel_key = format!("event:{}:channel", event_type);
        
        let serialized_b64 = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &serialized);
        
        let publish_data = serde_json::json!({
            "data": serialized_b64,
            "need_response": false,
            "request_id": null,
        });
        
        let payload = serde_json::to_vec(&publish_data)
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
        
        let _: () = redis::cmd("PUBLISH")
            .arg(&channel_key)
            .arg(&payload)
            .query(&mut *conn)
            .map_err(|e| crate::python::errors::ConnectionError::new_err(e.to_string()))?;
        
        Ok(())
    }

    fn get(&self, py: Python, event_type: &str, data: Bound<'_, PyAny>, timeout: f64) -> PyResult<PyObject> {
        let serialized = serialize_data(py, &data, self.serialization)?;
        
        let pool = self.get_or_create_connection_pool()?;
        let mut conn = pool.get()
            .map_err(|e| crate::python::errors::ConnectionError::new_err(e.to_string()))?;
        
        let request_id = uuid::Uuid::new_v4().to_string();
        let response_key = format!("event:response:{}", request_id);
        let stream_key = format!("event:{}:stream", event_type);
        
        let serialized_b64 = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &serialized);
        
        let publish_data = serde_json::json!({
            "data": serialized_b64,
            "need_response": true,
            "request_id": request_id,
            "reply_to": response_key,
            "timestamp": std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs_f64())
                .unwrap_or(0.0),
            "timeout": timeout,
        });
        
        let payload = serde_json::to_vec(&publish_data)
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
        
        let _: String = redis::cmd("XADD")
            .arg(&stream_key)
            .arg("*")
            .arg("payload")
            .arg(&payload)
            .query(&mut *conn)
            .map_err(|e| crate::python::errors::ConnectionError::new_err(e.to_string()))?;
        
        let blpop_timeout = if timeout >= 1.0 { timeout as usize } else { 1 };
        
        let result: Result<Option<(String, Vec<u8>)>, redis::RedisError> = py.allow_threads(|| {
            redis::cmd("BLPOP")
                .arg(&response_key)
                .arg(blpop_timeout)
                .query(&mut *conn)
        });
        
        let result = result.map_err(|e| crate::python::errors::ConnectionError::new_err(e.to_string()))?;
        
        let response_data = match result {
            Some((_, data)) => data,
            None => {
                let _: () = redis::cmd("DEL").arg(&response_key).query(&mut *conn).unwrap_or(());
                return Err(crate::python::errors::TimeoutError::new_err(
                    format!("RPC调用 {} 超时（{}s）", event_type, timeout)
                ));
            }
        };
        
        let _: () = redis::cmd("DEL").arg(&response_key).query(&mut *conn).unwrap_or(());
        
        let result_data: serde_json::Value = serde_json::from_slice(&response_data)
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
        
        if let Some(error) = result_data.get("error") {
            return Err(pyo3::exceptions::PyRuntimeError::new_err(
                format!("RPC Remote Error: {}", error)
            ));
        }
        
        let result_b64 = result_data.get("data")
            .and_then(|v| v.as_str())
            .unwrap_or_default();
        
        let result_bytes = base64::Engine::decode(&base64::engine::general_purpose::STANDARD, result_b64)
            .unwrap_or_default();
        
        let result = deserialize_data(py, &result_bytes, self.serialization)?;
        Ok(result)
    }

    fn has_subscribers(&self, event_type: &str) -> bool {
        self.router.has_subscribers(event_type)
    }

    fn has_rpc_handler(&self, event_type: &str) -> bool {
        self.router.has_rpc_handler(event_type)
    }

    fn get_subscribers(&self, py: Python, event_type: &str) -> Option<Vec<Py<PyAny>>> {
        self.router.get_subscribers(py, event_type)
    }

    fn get_rpc_handler(&self, py: Python, event_type: &str) -> Option<Py<PyAny>> {
        self.router.get_rpc_handler(py, event_type)
    }

    fn run(&self, py: Python, block: bool) -> PyResult<()> {
        {
            let mut running = self.running.write();
            *running = true;
        }

        let pool = self.get_or_create_connection_pool()?;
        let group_name = self.config.group_name.clone();
        let batch_size = self.config.batch_size;
        let block_timeout_ms = self.config.block_timeout_ms;
        let serialization = self.serialization;
        let router = Arc::clone(&self.router);
        let running = Arc::clone(&self.running);

        let on_start: Vec<Py<PyAny>> = self.on_start_hooks.read().iter().map(|h| h.clone_ref(py)).collect();
        let on_stop: Vec<Py<PyAny>> = self.on_stop_hooks.read().iter().map(|h| h.clone_ref(py)).collect();
        let on_tick: Vec<Py<PyAny>> = self.on_tick_hooks.read().iter().map(|h| h.clone_ref(py)).collect();
        let on_idle: Vec<Py<PyAny>> = self.on_idle_hooks.read().iter().map(|h| h.clone_ref(py)).collect();
        let idle_threshold = *self.idle_threshold_ms.read();

        let subscriber_event_types: Vec<String> = router.get_all_subscriber_event_types();
        let rpc_event_types: Vec<String> = router.get_all_rpc_event_types();
        let redis_url = self.config.redis_config.to_url();

        if block {
            py.allow_threads(|| {
                let _ = Self::run_loop_blocking(
                    &pool,
                    &group_name,
                    batch_size,
                    block_timeout_ms,
                    serialization,
                    &router,
                    &running,
                    &subscriber_event_types,
                    &rpc_event_types,
                    &on_start,
                    &on_stop,
                    &on_tick,
                    &on_idle,
                    idle_threshold,
                    &redis_url,
                );
            });
        } else {
            let pool_clone = pool.clone();
            let group_name = group_name.clone();
            let router = Arc::clone(&router);
            let running = Arc::clone(&self.running);
            let subscriber_event_types = subscriber_event_types.clone();
            let rpc_event_types = rpc_event_types.clone();
            let redis_url = redis_url.clone();

            std::thread::spawn(move || {
                let _ = Self::run_loop_blocking(
                    &pool_clone,
                    &group_name,
                    batch_size,
                    block_timeout_ms,
                    serialization,
                    &router,
                    &running,
                    &subscriber_event_types,
                    &rpc_event_types,
                    &on_start,
                    &on_stop,
                    &on_tick,
                    &on_idle,
                    idle_threshold,
                    &redis_url,
                );
            });
        }

        Ok(())
    }

    fn stop(&self) {
        let mut running = self.running.write();
        *running = false;
    }

    fn is_running(&self) -> bool {
        *self.running.read()
    }
}

impl EventAppCore {
    fn get_or_create_connection_pool(&self) -> PyResult<RedisConnectionPool> {
        {
            let guard = self.connection_pool.read();
            if let Some(pool) = guard.as_ref() {
                return Ok(pool.clone());
            }
        }
        
        let pool = RedisConnectionPool::new(self.config.redis_config.clone(), 10)
            .map_err(|e| crate::python::errors::ConnectionError::new_err(e.to_string()))?;
        
        {
            let mut guard = self.connection_pool.write();
            *guard = Some(pool.clone());
        }
        
        Ok(pool)
    }

    fn call_hooks(py: Python, hooks: &[Py<PyAny>]) {
        for hook in hooks {
            if let Err(e) = hook.call0(py) {
                eprintln!("Hook error: {}", e);
            }
        }
    }

    fn run_loop_blocking(
        pool: &RedisConnectionPool,
        group_name: &str,
        batch_size: usize,
        block_timeout_ms: usize,
        serialization: SerializationMethod,
        router: &Arc<EventRouter>,
        running: &Arc<RwLock<bool>>,
        subscriber_event_types: &[String],
        rpc_event_types: &[String],
        on_start: &[Py<PyAny>],
        on_stop: &[Py<PyAny>],
        on_tick: &[Py<PyAny>],
        on_idle: &[Py<PyAny>],
        idle_threshold: u64,
        redis_url: &str,
    ) -> PyResult<()> {
        let has_hooks = !on_start.is_empty() || !on_stop.is_empty() || !on_tick.is_empty() || !on_idle.is_empty();

        Python::with_gil(|py| {
            Self::call_hooks(py, on_start);
        });

        let mut conn = pool.get()
            .map_err(|e| crate::python::errors::ConnectionError::new_err(e.to_string()))?;

        let stream_keys: Vec<String> = rpc_event_types
            .iter()
            .map(|et| format!("event:{}:stream", et))
            .collect();

        for stream_key in &stream_keys {
            let _: Result<String, _> = redis::cmd("XGROUP")
                .arg("CREATE")
                .arg(stream_key)
                .arg(group_name)
                .arg("$")
                .arg("MKSTREAM")
                .query(&mut *conn);
        }

        let consumer_name = format!("consumer-{:?}", std::thread::current().id());
        let mut last_activity_time = Instant::now();

        let subscriber_channels: Vec<String> = subscriber_event_types
            .iter()
            .map(|et| format!("event:{}:channel", et))
            .collect();

        let subscriber_running = Arc::clone(running);
        let subscriber_router = Arc::clone(router);
        let subscriber_serialization = serialization;
        let redis_url = redis_url.to_string();

        let subscriber_thread = if !subscriber_channels.is_empty() {
            let channels = subscriber_channels.clone();
            Some(thread::spawn(move || {
                let client = redis::Client::open(redis_url.as_str()).ok();
                if let Some(client) = client {
                    if let Ok(mut conn) = client.get_connection() {
                        let _ = conn.set_read_timeout(Some(Duration::from_millis(100)));
                        
                        let channel_args: Vec<&str> = channels.iter().map(|s| s.as_str()).collect();
                        
                        let _: () = redis::cmd("SUBSCRIBE")
                            .arg(&channel_args)
                            .query(&mut conn)
                            .unwrap_or(());
                        
                        eprintln!("[Rust] Subscriber thread started, channels: {:?}", channels);
                        
                        let mut pubsub = conn.as_pubsub();
                        
                        loop {
                            if !*subscriber_running.read() {
                                break;
                            }
                            
                            match pubsub.get_message() {
                                Ok(msg) => {
                                    if let Ok(channel) = msg.get_channel::<String>() {
                                        if let Ok(payload) = msg.get_payload::<Vec<u8>>() {
                                            if !payload.is_empty() {
                                                if let Ok(publish_data) = serde_json::from_slice::<serde_json::Value>(&payload) {
                                                    let data_b64 = publish_data.get("data")
                                                        .and_then(|v| v.as_str())
                                                        .unwrap_or_default();
                                                    
                                                    if !data_b64.is_empty() {
                                                        let data = base64::Engine::decode(&base64::engine::general_purpose::STANDARD, data_b64)
                                                            .unwrap_or_default();
                                                        
                                                        let event_type = if channel.starts_with("event:") && channel.ends_with(":channel") {
                                                            &channel[6..channel.len()-8]
                                                        } else {
                                                            &channel
                                                        };
                                                        
                                                        Python::with_gil(|py| {
                                                            if let Some(handlers) = subscriber_router.get_subscribers(py, event_type) {
                                                                if let Ok(arg) = deserialize_data(py, &data, subscriber_serialization) {
                                                                    for handler in handlers {
                                                                        let _ = handler.call1(py, (arg.clone_ref(py),));
                                                                    }
                                                                }
                                                            }
                                                        });
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                                Err(_) => {
                                }
                            }
                        }
                    }
                }
            }))
        } else {
            None
        };

        loop {
            if !*running.read() {
                break;
            }

            let mut had_activity = false;

            if !stream_keys.is_empty() {
                let mut cmd = redis::cmd("XREADGROUP");
                cmd.arg("GROUP").arg(group_name).arg(&consumer_name);
                
                if batch_size > 0 {
                    cmd.arg("COUNT").arg(batch_size);
                }
                
                cmd.arg("BLOCK").arg(block_timeout_ms);
                cmd.arg("STREAMS");
                for stream_key in &stream_keys {
                    cmd.arg(stream_key);
                }
                for _ in &stream_keys {
                    cmd.arg(">");
                }
                
                let result: Result<Option<Vec<(String, Vec<(String, HashMap<Vec<u8>, Vec<u8>>)>)>>, _> = 
                    cmd.query(&mut *conn);

                if let Ok(Some(streams)) = result {
                    had_activity = true;
                    for (stream_name, messages) in streams {
                        for (message_id, fields) in messages {
                            let event_type = if stream_name.starts_with("event:") && stream_name.ends_with(":stream") {
                                &stream_name[6..stream_name.len()-7]
                            } else {
                                &stream_name
                            };

                            let payload_key = b"payload".to_vec();
                            if let Some(payload) = fields.get(&payload_key) {
                                if let Ok(publish_data) = serde_json::from_slice::<serde_json::Value>(payload) {
                                    let data_b64 = publish_data.get("data")
                                        .and_then(|v| v.as_str())
                                        .unwrap_or_default();
                                    
                                    let data = base64::Engine::decode(&base64::engine::general_purpose::STANDARD, data_b64)
                                        .unwrap_or_default();
                                    
                                    let need_response = publish_data.get("need_response")
                                        .and_then(|v| v.as_bool())
                                        .unwrap_or(false);
                                    
                                    let reply_to = publish_data.get("reply_to")
                                        .and_then(|v| v.as_str())
                                        .map(|s| s.to_string());
                                    
                                    let request_id = publish_data.get("request_id")
                                        .and_then(|v| v.as_str())
                                        .map(|s| s.to_string());

                                    if need_response {
                                        Python::with_gil(|py| {
                                            if let Some(handler) = router.get_rpc_handler(py, event_type) {
                                                if let Ok(arg) = deserialize_data(py, &data, serialization) {
                                                    let result = handler.call1(py, (arg,));
                                                    
                                                    if let Some(reply_key) = reply_to.clone() {
                                                        let response_data = match result {
                                                            Ok(res) => {
                                                                let bound_res = res.into_bound(py);
                                                                match serialize_data(py, &bound_res, serialization) {
                                                                    Ok(sr) => {
                                                                        let sr_b64 = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &sr);
                                                                        serde_json::json!({
                                                                            "request_id": request_id,
                                                                            "data": sr_b64,
                                                                        })
                                                                    }
                                                                    Err(e) => serde_json::json!({
                                                                        "request_id": request_id,
                                                                        "error": e.to_string(),
                                                                    }),
                                                                }
                                                            }
                                                            Err(e) => serde_json::json!({
                                                                "request_id": request_id,
                                                                "error": e.to_string(),
                                                            }),
                                                        };
                                                        
                                                        let response_bytes = serde_json::to_vec(&response_data).unwrap_or_default();
                                                        if let Ok(mut reply_conn) = pool.get() {
                                                            let _: Result<(), _> = redis::cmd("RPUSH")
                                                                .arg(&reply_key)
                                                                .arg(&response_bytes)
                                                                .query(&mut *reply_conn);
                                                            let _: Result<(), _> = redis::cmd("EXPIRE")
                                                                .arg(&reply_key)
                                                                .arg(60)
                                                                .query(&mut *reply_conn);
                                                        }
                                                    }
                                                }
                                            }
                                        });
                                    }
                                }
                            }

                            let _: Result<(), _> = redis::cmd("XACK")
                                .arg(&stream_name)
                                .arg(group_name)
                                .arg(&message_id)
                                .query(&mut *conn);
                            let _: Result<(), _> = redis::cmd("XDEL")
                                .arg(&stream_name)
                                .arg(&message_id)
                                .query(&mut *conn);
                        }
                    }
                }
            } else {
                std::thread::sleep(Duration::from_millis(block_timeout_ms as u64));
            }

            if has_hooks {
                Python::with_gil(|py| {
                    Self::call_hooks(py, on_tick);
                });

                if !had_activity {
                    let idle_time_ms = last_activity_time.elapsed().as_millis() as u64;
                    if idle_time_ms > idle_threshold {
                        Python::with_gil(|py| {
                            Self::call_hooks(py, on_idle);
                        });
                    }
                } else {
                    last_activity_time = Instant::now();
                }
            }
        }

        if let Some(handle) = subscriber_thread {
            let _ = handle.join();
        }

        Python::with_gil(|py| {
            Self::call_hooks(py, on_stop);
        });

        Ok(())
    }
}
