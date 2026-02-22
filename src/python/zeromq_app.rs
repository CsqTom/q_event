use crate::core::EventRouter;
use crate::serialization::{deserialize_data, serialize_data, SerializationMethod};
use crate::transport::zeromq::{ZmqClient, ZmqConfig};
use pyo3::prelude::*;
use std::sync::Arc;

#[pyclass]
pub struct EventAppZmq {
    config: ZmqConfig,
    zmq_client: ZmqClient,
    router: Arc<EventRouter>,
    serialization: SerializationMethod,
}

#[pymethods]
impl EventAppZmq {
    #[new]
    #[pyo3(signature = (zmq_config=None, group_name="event_app_group", serialization="msgpack", max_workers=4, batch_size=10, block_timeout_ms=50))]
    fn new(
        zmq_config: Option<Bound<'_, pyo3::types::PyDict>>,
        group_name: &str,
        serialization: &str,
        max_workers: usize,
        batch_size: usize,
        block_timeout_ms: usize,
    ) -> PyResult<Self> {
        let config = match zmq_config {
            Some(dict) => ZmqConfig::from_dict(&dict)?,
            None => ZmqConfig::default(),
        };

        let serialization = SerializationMethod::from(serialization);
        
        let _ = (group_name, max_workers, batch_size, block_timeout_ms);

        let zmq_client = ZmqClient::new(config.clone())
            .map_err(|e| crate::python::errors::ConnectionError::new_err(e.to_string()))?;

        Ok(Self {
            config,
            zmq_client,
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
        
        let publish_data = serde_json::json!({
            "event_type": event_type,
            "data": serialized,
            "need_response": false,
            "request_id": null,
        });
        
        let payload = serde_json::to_vec(&publish_data)
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
        
        self.zmq_client.publish(&payload)
            .map_err(|e| crate::python::errors::ConnectionError::new_err(e.to_string()))?;
        
        Ok(())
    }

    fn get(&self, py: Python, event_type: &str, data: Bound<'_, PyAny>, timeout: f64) -> PyResult<PyObject> {
        let serialized = serialize_data(py, &data, self.serialization)?;
        
        let request_id = uuid::Uuid::new_v4().to_string();
        
        let publish_data = serde_json::json!({
            "event_type": event_type,
            "data": serialized,
            "need_response": true,
            "request_id": request_id,
            "timestamp": std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs_f64())
                .unwrap_or(0.0),
            "timeout": timeout,
        });
        
        let payload = serde_json::to_vec(&publish_data)
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
        
        let timeout_ms = (timeout * 1000.0) as u64;
        
        let response_data = self.zmq_client.rpc_call(&payload, timeout_ms)
            .map_err(|e| crate::python::errors::TimeoutError::new_err(e.to_string()))?;
        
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

    #[getter]
    fn event_endpoint(&self) -> &str {
        &self.config.event_endpoint
    }

    #[getter]
    fn rpc_endpoint(&self) -> &str {
        &self.config.rpc_endpoint
    }
}
