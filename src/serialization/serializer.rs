use pyo3::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SerializationMethod {
    Msgpack,
    Pickle,
}

impl Default for SerializationMethod {
    fn default() -> Self {
        Self::Msgpack
    }
}

impl From<&str> for SerializationMethod {
    fn from(s: &str) -> Self {
        match s.to_lowercase().as_str() {
            "msgpack" => Self::Msgpack,
            "pickle" => Self::Pickle,
            _ => Self::Msgpack,
        }
    }
}

pub fn serialize_data(py: Python, data: &Bound<'_, PyAny>, method: SerializationMethod) -> PyResult<Vec<u8>> {
    match method {
        SerializationMethod::Msgpack => {
            let bytes = super::msgpack::serialize(py, data)?;
            Ok(bytes)
        }
        SerializationMethod::Pickle => {
            let pickle = py.import_bound("pickle")?;
            let bytes: Vec<u8> = pickle.call_method1("dumps", (data,))?.extract()?;
            Ok(bytes)
        }
    }
}

pub fn deserialize_data(py: Python, data: &[u8], method: SerializationMethod) -> PyResult<PyObject> {
    match method {
        SerializationMethod::Msgpack => {
            super::msgpack::deserialize(py, data)
        }
        SerializationMethod::Pickle => {
            let pickle = py.import_bound("pickle")?;
            let obj: PyObject = pickle.call_method1("loads", (data,))?.extract()?;
            Ok(obj)
        }
    }
}
