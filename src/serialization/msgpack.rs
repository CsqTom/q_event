use pyo3::prelude::*;

pub fn serialize(py: Python, data: &Bound<'_, PyAny>) -> PyResult<Vec<u8>> {
    let msgpack = py.import_bound("msgpack")?;
    let packed: Vec<u8> = msgpack
        .call_method1("packb", (data,))?
        .extract()?;
    Ok(packed)
}

pub fn deserialize(py: Python, data: &[u8]) -> PyResult<PyObject> {
    let msgpack = py.import_bound("msgpack")?;
    let kwargs = pyo3::types::PyDict::new_bound(py);
    kwargs.set_item("raw", false)?;
    let obj: PyObject = msgpack.call_method("unpackb", (data,), Some(&kwargs))?.extract()?;
    Ok(obj)
}
