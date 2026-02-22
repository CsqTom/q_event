use pyo3::create_exception;
use pyo3::prelude::*;

create_exception!(q_event, EventSchemaError, pyo3::exceptions::PyValueError);
create_exception!(q_event, ConnectionError, pyo3::exceptions::PyConnectionError);
create_exception!(q_event, TimeoutError, pyo3::exceptions::PyTimeoutError);
create_exception!(q_event, SerializationError, pyo3::exceptions::PyValueError);

pub fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("EventSchemaError", m.py().get_type_bound::<EventSchemaError>())?;
    m.add("ConnectionError", m.py().get_type_bound::<ConnectionError>())?;
    m.add("TimeoutError", m.py().get_type_bound::<TimeoutError>())?;
    m.add("SerializationError", m.py().get_type_bound::<SerializationError>())?;
    Ok(())
}
