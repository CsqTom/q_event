use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList};
use std::io::Cursor;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum SerializationMethod {
    Msgpack,
    MsgpackRust,
    Pickle,
    Raw,
}

impl Default for SerializationMethod {
    fn default() -> Self {
        Self::MsgpackRust
    }
}

impl From<&str> for SerializationMethod {
    fn from(s: &str) -> Self {
        match s.to_lowercase().as_str() {
            "msgpack" => Self::Msgpack,
            "msgpack_rust" | "msgpack-rust" => Self::MsgpackRust,
            "pickle" => Self::Pickle,
            "raw" => Self::Raw,
            _ => Self::MsgpackRust,
        }
    }
}

pub fn serialize_event(
    py: Python,
    event_type: &str,
    data: &Bound<'_, PyAny>,
    need_response: bool,
    request_id: Option<String>,
    timeout: Option<f64>,
    method: SerializationMethod,
) -> PyResult<Vec<u8>> {
    let serialized_data = serialize_data(py, data, method)?;
    
    let timestamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0);
    
    let mut buf = Vec::with_capacity(serialized_data.len() + 256);
    
    let map_len = if timeout.is_some() { 6 } else { 5 };
    rmpv::encode::write_value(&mut buf, &rmpv::Value::from(map_len as u32))
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    
    rmpv::encode::write_value(&mut buf, &rmpv::Value::from("event_type"))
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    rmpv::encode::write_value(&mut buf, &rmpv::Value::from(event_type))
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    
    rmpv::encode::write_value(&mut buf, &rmpv::Value::from("data"))
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    rmpv::encode::write_value(&mut buf, &rmpv::Value::from(serialized_data.as_slice()))
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    
    rmpv::encode::write_value(&mut buf, &rmpv::Value::from("need_response"))
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    rmpv::encode::write_value(&mut buf, &rmpv::Value::from(need_response))
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    
    rmpv::encode::write_value(&mut buf, &rmpv::Value::from("request_id"))
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    match &request_id {
        Some(id) => rmpv::encode::write_value(&mut buf, &rmpv::Value::from(id.as_str())),
        None => rmpv::encode::write_value(&mut buf, &rmpv::Value::Nil),
    }
    .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    
    rmpv::encode::write_value(&mut buf, &rmpv::Value::from("timestamp"))
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    rmpv::encode::write_value(&mut buf, &rmpv::Value::from(timestamp))
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    
    if let Some(t) = timeout {
        rmpv::encode::write_value(&mut buf, &rmpv::Value::from("timeout"))
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
        rmpv::encode::write_value(&mut buf, &rmpv::Value::from(t))
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    }
    
    Ok(buf)
}

pub fn serialize_data(py: Python, data: &Bound<'_, PyAny>, method: SerializationMethod) -> PyResult<Vec<u8>> {
    match method {
        SerializationMethod::Raw => {
            if let Ok(py_bytes) = data.downcast::<PyBytes>() {
                return Ok(py_bytes.as_bytes().to_vec());
            }
            if let Ok(bytes) = data.extract::<Vec<u8>>() {
                return Ok(bytes);
            }
            Err(pyo3::exceptions::PyTypeError::new_err(
                "Raw serialization requires bytes-like object"
            ))
        }
        SerializationMethod::MsgpackRust => {
            serialize_py_value_rust(py, data)
        }
        SerializationMethod::Msgpack => {
            let msgpack = py.import_bound("msgpack")?;
            let bytes: Vec<u8> = msgpack
                .call_method1("packb", (data,))?
                .extract()?;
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
        SerializationMethod::Raw => {
            Ok(PyBytes::new_bound(py, data).into())
        }
        SerializationMethod::MsgpackRust => {
            deserialize_py_value_rust(py, data)
        }
        SerializationMethod::Msgpack => {
            let msgpack = py.import_bound("msgpack")?;
            let kwargs = pyo3::types::PyDict::new_bound(py);
            kwargs.set_item("raw", false)?;
            let obj: PyObject = msgpack.call_method("unpackb", (data,), Some(&kwargs))?.extract()?;
            Ok(obj)
        }
        SerializationMethod::Pickle => {
            let pickle = py.import_bound("pickle")?;
            let obj: PyObject = pickle.call_method1("loads", (data,))?.extract()?;
            Ok(obj)
        }
    }
}

fn serialize_py_value_rust(py: Python, data: &Bound<'_, PyAny>) -> PyResult<Vec<u8>> {
    if let Ok(py_bytes) = data.downcast::<PyBytes>() {
        let bytes = py_bytes.as_bytes();
        let mut buf = Vec::with_capacity(bytes.len() + 16);
        rmpv::encode::write_value(&mut buf, &rmpv::Value::from(bytes))
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
        return Ok(buf);
    }
    
    if let Ok(bytes) = data.extract::<Vec<u8>>() {
        let mut buf = Vec::with_capacity(bytes.len() + 16);
        rmpv::encode::write_value(&mut buf, &rmpv::Value::from(bytes.as_slice()))
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
        return Ok(buf);
    }
    
    if let Ok(s) = data.extract::<String>() {
        let mut buf = Vec::with_capacity(s.len() + 16);
        rmpv::encode::write_value(&mut buf, &rmpv::Value::from(s.as_str()))
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
        return Ok(buf);
    }
    
    if let Ok(i) = data.extract::<i64>() {
        let mut buf = Vec::with_capacity(16);
        rmpv::encode::write_value(&mut buf, &rmpv::Value::from(i))
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
        return Ok(buf);
    }
    
    if let Ok(f) = data.extract::<f64>() {
        let mut buf = Vec::with_capacity(16);
        rmpv::encode::write_value(&mut buf, &rmpv::Value::from(f))
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
        return Ok(buf);
    }
    
    if let Ok(b) = data.extract::<bool>() {
        let mut buf = Vec::with_capacity(1);
        rmpv::encode::write_value(&mut buf, &rmpv::Value::from(b))
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
        return Ok(buf);
    }
    
    if data.is_none() {
        let mut buf = Vec::with_capacity(1);
        rmpv::encode::write_value(&mut buf, &rmpv::Value::Nil)
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
        return Ok(buf);
    }
    
    if let Ok(list) = data.downcast::<PyList>() {
        let len = list.len();
        let mut values = Vec::with_capacity(len);
        for item in list.iter() {
            let item_value = py_to_rmpv_value(py, &item)?;
            values.push(item_value);
        }
        let mut buf = Vec::with_capacity(len * 32 + 16);
        rmpv::encode::write_value(&mut buf, &rmpv::Value::Array(values))
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
        return Ok(buf);
    }
    
    if let Ok(dict) = data.downcast::<PyDict>() {
        let len = dict.len();
        let mut map: Vec<(rmpv::Value, rmpv::Value)> = Vec::with_capacity(len);
        for (key, value) in dict.iter() {
            if let Ok(key_str) = key.extract::<String>() {
                let value_rmpv = py_to_rmpv_value(py, &value)?;
                map.push((rmpv::Value::from(key_str), value_rmpv));
            }
        }
        let mut buf = Vec::with_capacity(len * 64 + 16);
        rmpv::encode::write_value(&mut buf, &rmpv::Value::Map(map))
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
        return Ok(buf);
    }
    
    let msgpack = py.import_bound("msgpack")?;
    let bytes: Vec<u8> = msgpack.call_method1("packb", (data,))?.extract()?;
    Ok(bytes)
}

fn py_to_rmpv_value(py: Python, data: &Bound<'_, PyAny>) -> PyResult<rmpv::Value> {
    if let Ok(py_bytes) = data.downcast::<PyBytes>() {
        return Ok(rmpv::Value::from(py_bytes.as_bytes().to_vec()));
    }
    
    if let Ok(bytes) = data.extract::<Vec<u8>>() {
        return Ok(rmpv::Value::from(bytes));
    }
    
    if let Ok(s) = data.extract::<String>() {
        return Ok(rmpv::Value::from(s));
    }
    
    if let Ok(i) = data.extract::<i64>() {
        return Ok(rmpv::Value::from(i));
    }
    
    if let Ok(f) = data.extract::<f64>() {
        return Ok(rmpv::Value::from(f));
    }
    
    if let Ok(b) = data.extract::<bool>() {
        return Ok(rmpv::Value::from(b));
    }
    
    if data.is_none() {
        return Ok(rmpv::Value::Nil);
    }
    
    if let Ok(list) = data.downcast::<PyList>() {
        let len = list.len();
        let mut values = Vec::with_capacity(len);
        for item in list.iter() {
            let item_value = py_to_rmpv_value(py, &item)?;
            values.push(item_value);
        }
        return Ok(rmpv::Value::Array(values));
    }
    
    if let Ok(dict) = data.downcast::<PyDict>() {
        let len = dict.len();
        let mut map: Vec<(rmpv::Value, rmpv::Value)> = Vec::with_capacity(len);
        for (key, value) in dict.iter() {
            if let Ok(key_str) = key.extract::<String>() {
                let value_rmpv = py_to_rmpv_value(py, &value)?;
                map.push((rmpv::Value::from(key_str), value_rmpv));
            }
        }
        return Ok(rmpv::Value::Map(map));
    }
    
    let msgpack = py.import_bound("msgpack")?;
    let bytes: Vec<u8> = msgpack.call_method1("packb", (data,))?.extract()?;
    let mut cursor = Cursor::new(&bytes);
    let value = rmpv::decode::read_value(&mut cursor)
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    Ok(value)
}

fn deserialize_py_value_rust(py: Python, data: &[u8]) -> PyResult<PyObject> {
    let mut cursor = Cursor::new(data);
    let value: rmpv::Value = rmpv::decode::read_value(&mut cursor)
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    
    rust_value_to_py(py, &value)
}

fn rust_value_to_py(py: Python, value: &rmpv::Value) -> PyResult<PyObject> {
    match value {
        rmpv::Value::Nil => Ok(py.None()),
        rmpv::Value::Boolean(b) => Ok((*b).into_py(py)),
        rmpv::Value::Integer(i) => {
            if let Some(v) = i.as_i64() {
                Ok(v.into_py(py))
            } else if let Some(v) = i.as_u64() {
                Ok(v.into_py(py))
            } else {
                Ok(i64::MAX.into_py(py))
            }
        }
        rmpv::Value::F32(f) => Ok((*f).into_py(py)),
        rmpv::Value::F64(f) => Ok((*f).into_py(py)),
        rmpv::Value::String(s) => {
            let str_val = s.as_str().unwrap_or("");
            Ok(str_val.to_string().into_py(py))
        }
        rmpv::Value::Binary(b) => Ok(PyBytes::new_bound(py, b).into()),
        rmpv::Value::Array(arr) => {
            let list = PyList::empty_bound(py);
            for item in arr {
                let py_item = rust_value_to_py(py, item)?;
                list.append(py_item)?;
            }
            Ok(list.into())
        }
        rmpv::Value::Map(map) => {
            let dict = PyDict::new_bound(py);
            for (key, value) in map {
                if let rmpv::Value::String(k) = key {
                    let key_str = k.as_str().unwrap_or("");
                    let py_value = rust_value_to_py(py, value)?;
                    dict.set_item(key_str, py_value)?;
                }
            }
            Ok(dict.into())
        }
        rmpv::Value::Ext(_, _) => {
            Err(pyo3::exceptions::PyValueError::new_err("Extension types not supported"))
        }
    }
}

pub fn deserialize_response(_py: Python, data: &[u8], _method: SerializationMethod) -> PyResult<(Option<String>, Option<Vec<u8>>)> {
    let mut cursor = Cursor::new(data);
    let value: rmpv::Value = rmpv::decode::read_value(&mut cursor)
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    
    let mut error: Option<String> = None;
    let mut result_data: Option<Vec<u8>> = None;
    
    if let rmpv::Value::Map(map) = &value {
        for (key, val) in map {
            if let rmpv::Value::String(k) = key {
                let key_str = k.as_str().unwrap_or("");
                match key_str {
                    "error" => {
                        if let rmpv::Value::String(e) = val {
                            let s = e.as_str().unwrap_or("");
                            if !s.is_empty() {
                                error = Some(s.to_string());
                            }
                        }
                    }
                    "data" => {
                        if let rmpv::Value::Binary(d) = val {
                            result_data = Some(d.clone());
                        }
                    }
                    _ => {}
                }
            }
        }
    }
    
    Ok((error, result_data))
}
