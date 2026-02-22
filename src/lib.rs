mod core;
mod python;
mod runtime;
mod serialization;
mod transport;

use pyo3::prelude::*;

#[pymodule]
fn q_event(m: &Bound<'_, PyModule>) -> PyResult<()> {
    python::register_module(m)?;
    Ok(())
}
