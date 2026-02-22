use crate::transport::redis::RedisConfig;
use redis::aio::MultiplexedConnection;
use redis::AsyncCommands;
use std::sync::Arc;
use tokio::sync::RwLock;

#[derive(Debug)]
pub enum AsyncRedisError {
    Connection(String),
    Send(String),
    Receive(String),
    Timeout(String),
}

impl std::fmt::Display for AsyncRedisError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AsyncRedisError::Connection(msg) => write!(f, "Connection failed: {}", msg),
            AsyncRedisError::Send(msg) => write!(f, "Send failed: {}", msg),
            AsyncRedisError::Receive(msg) => write!(f, "Receive failed: {}", msg),
            AsyncRedisError::Timeout(msg) => write!(f, "Timeout: {}", msg),
        }
    }
}

impl std::error::Error for AsyncRedisError {}

pub struct AsyncRedisClient {
    config: RedisConfig,
    connection: Arc<RwLock<Option<MultiplexedConnection>>>,
}

impl AsyncRedisClient {
    pub fn new(config: RedisConfig) -> Self {
        Self {
            config,
            connection: Arc::new(RwLock::new(None)),
        }
    }

    async fn get_connection(&self) -> Result<MultiplexedConnection, AsyncRedisError> {
        let client = redis::Client::open(self.config.to_url())
            .map_err(|e| AsyncRedisError::Connection(e.to_string()))?;
        
        client
            .get_multiplexed_async_connection()
            .await
            .map_err(|e| AsyncRedisError::Connection(e.to_string()))
    }

    pub async fn ensure_connection(&self) -> Result<(), AsyncRedisError> {
        let mut guard = self.connection.write().await;
        if guard.is_none() {
            let conn = self.get_connection().await?;
            *guard = Some(conn);
        }
        Ok(())
    }

    pub async fn publish(&self, stream: &str, data: &[u8]) -> Result<(), AsyncRedisError> {
        let mut guard = self.connection.write().await;
        
        if let Some(ref mut conn) = *guard {
            let _: () = conn.xadd(stream, "*", &[("data", data)])
                .await
                .map_err(|e| AsyncRedisError::Send(e.to_string()))?;
        } else {
            let mut conn = self.get_connection().await?;
            let _: () = conn.xadd(stream, "*", &[("data", data)])
                .await
                .map_err(|e| AsyncRedisError::Send(e.to_string()))?;
            *guard = Some(conn);
        }
        
        Ok(())
    }

    pub async fn lpush(&self, key: &str, data: &[u8]) -> Result<(), AsyncRedisError> {
        let mut guard = self.connection.write().await;
        
        if let Some(ref mut conn) = *guard {
            let _: () = conn.lpush(key, data)
                .await
                .map_err(|e| AsyncRedisError::Send(e.to_string()))?;
        } else {
            let mut conn = self.get_connection().await?;
            let _: () = conn.lpush(key, data)
                .await
                .map_err(|e| AsyncRedisError::Send(e.to_string()))?;
            *guard = Some(conn);
        }
        
        Ok(())
    }

    pub async fn brpop(&self, key: &str, timeout: u64) -> Result<Option<Vec<u8>>, AsyncRedisError> {
        let mut guard = self.connection.write().await;
        
        let result: Option<(String, Vec<u8>)> = if let Some(ref mut conn) = *guard {
            conn.brpop(key, timeout as f64)
                .await
                .map_err(|e| AsyncRedisError::Receive(e.to_string()))?
        } else {
            let mut conn = self.get_connection().await?;
            let result = conn.brpop(key, timeout as f64)
                .await
                .map_err(|e| AsyncRedisError::Receive(e.to_string()))?;
            *guard = Some(conn);
            result
        };
        
        Ok(result.map(|(_, data)| data))
    }

    pub async fn set(&self, key: &str, value: &[u8], ttl: Option<u64>) -> Result<(), AsyncRedisError> {
        let mut guard = self.connection.write().await;
        
        if let Some(ref mut conn) = *guard {
            if let Some(ttl_secs) = ttl {
                let _: () = conn.set_ex(key, value, ttl_secs)
                    .await
                    .map_err(|e| AsyncRedisError::Send(e.to_string()))?;
            } else {
                let _: () = conn.set(key, value)
                    .await
                    .map_err(|e| AsyncRedisError::Send(e.to_string()))?;
            }
        } else {
            let mut conn = self.get_connection().await?;
            if let Some(ttl_secs) = ttl {
                let _: () = conn.set_ex(key, value, ttl_secs)
                    .await
                    .map_err(|e| AsyncRedisError::Send(e.to_string()))?;
            } else {
                let _: () = conn.set(key, value)
                    .await
                    .map_err(|e| AsyncRedisError::Send(e.to_string()))?;
            }
            *guard = Some(conn);
        }
        
        Ok(())
    }

    pub async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, AsyncRedisError> {
        let mut guard = self.connection.write().await;
        
        let result: Option<Vec<u8>> = if let Some(ref mut conn) = *guard {
            conn.get(key)
                .await
                .map_err(|e| AsyncRedisError::Receive(e.to_string()))?
        } else {
            let mut conn = self.get_connection().await?;
            let result = conn.get(key)
                .await
                .map_err(|e| AsyncRedisError::Receive(e.to_string()))?;
            *guard = Some(conn);
            result
        };
        
        Ok(result)
    }
}

impl Clone for AsyncRedisClient {
    fn clone(&self) -> Self {
        Self {
            config: self.config.clone(),
            connection: Arc::new(RwLock::new(None)),
        }
    }
}
