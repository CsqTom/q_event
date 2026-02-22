use pyo3::prelude::*;

pub use crate::transport::redis::RedisConfig;

#[derive(Debug, Clone)]
pub struct EventAppConfig {
    pub redis_config: RedisConfig,
    pub group_name: String,
    pub serialization: String,
    pub max_workers: usize,
    pub batch_size: usize,
    pub block_timeout_ms: usize,
}

impl Default for EventAppConfig {
    fn default() -> Self {
        Self {
            redis_config: RedisConfig::default(),
            group_name: "event_app_group".to_string(),
            serialization: "msgpack".to_string(),
            max_workers: 4,
            batch_size: 10,
            block_timeout_ms: 50,
        }
    }
}

impl EventAppConfig {
    pub fn from_kwargs(
        redis_config: Option<&Bound<'_, pyo3::types::PyDict>>,
        group_name: Option<&str>,
        serialization: Option<&str>,
        max_workers: Option<usize>,
        batch_size: Option<usize>,
        block_timeout_ms: Option<usize>,
    ) -> PyResult<Self> {
        let redis_config = match redis_config {
            Some(dict) => {
                let host: String = dict
                    .get_item("host")?
                    .map(|v| v.extract())
                    .transpose()?
                    .unwrap_or_else(|| "127.0.0.1".to_string());

                let port: u16 = dict
                    .get_item("port")?
                    .map(|v| v.extract())
                    .transpose()?
                    .unwrap_or(6379);

                let db: i64 = dict
                    .get_item("db")?
                    .map(|v| v.extract())
                    .transpose()?
                    .unwrap_or(0);

                RedisConfig { host, port, db }
            }
            None => RedisConfig::default(),
        };

        Ok(Self {
            redis_config,
            group_name: group_name.unwrap_or("event_app_group").to_string(),
            serialization: serialization.unwrap_or("msgpack").to_string(),
            max_workers: max_workers.unwrap_or(4),
            batch_size: batch_size.unwrap_or(10),
            block_timeout_ms: block_timeout_ms.unwrap_or(50),
        })
    }
}
