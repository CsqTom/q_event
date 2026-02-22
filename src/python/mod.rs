mod config;
mod errors;
mod redis_app;
mod zeromq_app;

use pyo3::prelude::*;

pub use config::EventAppConfig;
pub use errors::*;
pub use redis_app::EventAppCore;
pub use zeromq_app::EventAppZmq;

pub fn register_module(m: &Bound<'_, PyModule>) -> PyResult<()> {
    errors::register(m)?;
    m.add_class::<redis_app::EventAppCore>()?;
    m.add_class::<zeromq_app::EventAppZmq>()?;
    Ok(())
}
