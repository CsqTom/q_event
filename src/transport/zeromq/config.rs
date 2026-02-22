use pyo3::types::{PyAnyMethods, PyDictMethods};
use std::env;

#[derive(Debug, Clone)]
pub struct ZmqConfig {
    pub event_endpoint: String,
    pub rpc_endpoint: String,
}

impl Default for ZmqConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl ZmqConfig {
    pub fn new() -> Self {
        if env::consts::OS == "windows" {
            Self {
                event_endpoint: "tcp://127.0.0.1:5555".to_string(),
                rpc_endpoint: "tcp://127.0.0.1:5556".to_string(),
            }
        } else {
            Self {
                event_endpoint: Self::ipc_endpoint("event_app_event.sock"),
                rpc_endpoint: Self::ipc_endpoint("event_app_rpc.sock"),
            }
        }
    }

    fn ipc_endpoint(name: &str) -> String {
        let path = env::temp_dir().join(name);
        format!("ipc://{}", path.to_string_lossy().replace('\\', "/"))
    }

    pub fn from_dict(dict: &pyo3::Bound<'_, pyo3::types::PyDict>) -> pyo3::PyResult<Self> {
        let default = Self::new();
        
        let event_endpoint: String = dict
            .get_item("event_endpoint")?
            .map(|v| v.extract())
            .transpose()?
            .unwrap_or(default.event_endpoint);

        let rpc_endpoint: String = dict
            .get_item("rpc_endpoint")?
            .map(|v| v.extract())
            .transpose()?
            .unwrap_or(default.rpc_endpoint);

        Ok(Self {
            event_endpoint,
            rpc_endpoint,
        })
    }
}
