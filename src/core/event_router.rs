use dashmap::DashMap;
use parking_lot::RwLock;
use pyo3::prelude::*;
use std::collections::HashMap;
use std::sync::Arc;

pub struct PyCallbackWrapper {
    inner: Arc<Py<PyAny>>,
}

impl PyCallbackWrapper {
    pub fn new(callback: Py<PyAny>) -> Self {
        Self {
            inner: Arc::new(callback),
        }
    }

    pub fn get(&self, py: Python) -> Py<PyAny> {
        self.inner.clone_ref(py)
    }
}

pub struct EventRouter {
    subscribers: DashMap<String, Vec<PyCallbackWrapper>>,
    rpc_handlers: RwLock<HashMap<String, PyCallbackWrapper>>,
}

impl EventRouter {
    pub fn new() -> Self {
        Self {
            subscribers: DashMap::new(),
            rpc_handlers: RwLock::new(HashMap::new()),
        }
    }

    pub fn register_subscriber(&self, event_type: &str, callback: Py<PyAny>) {
        self.subscribers
            .entry(event_type.to_string())
            .or_insert_with(Vec::new)
            .push(PyCallbackWrapper::new(callback));
    }

    pub fn register_rpc_handler(&self, event_type: &str, callback: Py<PyAny>) {
        let mut handlers = self.rpc_handlers.write();
        handlers.insert(event_type.to_string(), PyCallbackWrapper::new(callback));
    }

    pub fn get_subscribers(&self, py: Python, event_type: &str) -> Option<Vec<Py<PyAny>>> {
        self.subscribers.get(event_type).map(|v| {
            v.iter().map(|w| w.get(py)).collect()
        })
    }

    pub fn get_rpc_handler(&self, py: Python, event_type: &str) -> Option<Py<PyAny>> {
        let handlers = self.rpc_handlers.read();
        handlers.get(event_type).map(|w| w.get(py))
    }

    pub fn has_subscribers(&self, event_type: &str) -> bool {
        self.subscribers.contains_key(event_type)
    }

    pub fn has_rpc_handler(&self, event_type: &str) -> bool {
        let handlers = self.rpc_handlers.read();
        handlers.contains_key(event_type)
    }

    pub fn get_all_subscriber_event_types(&self) -> Vec<String> {
        self.subscribers.iter().map(|entry| entry.key().clone()).collect()
    }

    pub fn get_all_rpc_event_types(&self) -> Vec<String> {
        let handlers = self.rpc_handlers.read();
        handlers.keys().cloned().collect()
    }
}

impl Default for EventRouter {
    fn default() -> Self {
        Self::new()
    }
}
