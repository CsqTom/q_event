use crate::core::EventRouter;
use crate::serialization::{deserialize_data, serialize_data, SerializationMethod};
use crate::transport::redis::{RedisClient, RedisConfig};
use pyo3::prelude::*;
use std::sync::Arc;
use parking_lot::RwLock;

#[pyclass]
pub struct EventAppCore {
    config: crate::python::config::EventAppConfig,
    redis_client: Arc<RwLock<Option<RedisClient>>>,
    router: Arc<EventRouter>,
    serialization: SerializationMethod,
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
            redis_client: Arc::new(RwLock::new(None)),
            router: Arc::new(EventRouter::new()),
            serialization,
        })
    }

    fn register_subscriber(&self, event_type: &str, callback: Py<PyAny>) {
        self.router.register_subscriber(event_type, callback);
    }

    fn register_rpc_handler(&self, event_type: &str, callback: Py<PyAny>) {
        self.router.register_rpc_handler(event_type, callback);
    }

    fn publish(&self, py: Python, event_type: &str, data: Bound<'_, PyAny>) -> PyResult<()> {
        let serialized = serialize_data(py, &data, self.serialization)?;
        
        let client = self.get_or_create_redis_client()?;
        
        let channel_key = format!("event:{}:channel", event_type);
        
        let publish_data = serde_json::json!({
            "data": serialized,
            "need_response": false,
            "request_id": null,
        });
        
        let payload = serde_json::to_vec(&publish_data)
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
        
        client.publish(&channel_key, &payload)
            .map_err(|e| crate::python::errors::ConnectionError::new_err(e.to_string()))?;
        
        Ok(())
    }

    fn get(&self, py: Python, event_type: &str, data: Bound<'_, PyAny>, timeout: f64) -> PyResult<PyObject> {
        let serialized = serialize_data(py, &data, self.serialization)?;
        
        let client = self.get_or_create_redis_client()?;
        
        let request_id = uuid::Uuid::new_v4().to_string();
        let response_key = format!("event:response:{}", request_id);
        
        let stream_key = format!("event:{}:stream", event_type);
        
        let publish_data = serde_json::json!({
            "data": serialized,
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
        
        client.xadd(&stream_key, &payload)
            .map_err(|e| crate::python::errors::ConnectionError::new_err(e.to_string()))?;
        
        let blpop_timeout = if timeout >= 1.0 { timeout as usize } else { 1 };
        
        let result = client.blpop(&response_key, blpop_timeout)
            .map_err(|e| crate::python::errors::ConnectionError::new_err(e.to_string()))?;
        
        let response_data = match result {
            Some(data) => data,
            None => {
                let _ = client.delete(&response_key);
                return Err(crate::python::errors::TimeoutError::new_err(
                    format!("RPC调用 {} 超时（{}s）", event_type, timeout)
                ));
            }
        };
        
        let _ = client.delete(&response_key);
        
        let result_data: serde_json::Value = serde_json::from_slice(&response_data)
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
        
        if let Some(error) = result_data.get("error") {
            return Err(pyo3::exceptions::PyRuntimeError::new_err(
                format!("RPC Remote Error: {}", error)
            ));
        }
        
        let result_bytes = result_data.get("data")
            .and_then(|v| v.as_str())
            .map(|s| s.as_bytes())
            .unwrap_or_default();
        
        let result = deserialize_data(py, result_bytes, self.serialization)?;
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
}

impl EventAppCore {
    fn get_or_create_redis_client(&self) -> PyResult<RedisClient> {
        {
            let guard = self.redis_client.read();
            if let Some(client) = guard.as_ref() {
                return Ok(client.clone());
            }
        }
        
        let client = RedisClient::new(self.config.redis_config.clone())
            .map_err(|e| crate::python::errors::ConnectionError::new_err(e.to_string()))?;
        
        {
            let mut guard = self.redis_client.write();
            *guard = Some(client.clone());
        }
        
        Ok(client)
    }
}
