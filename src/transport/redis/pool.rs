use redis::{Client, Connection};
use std::sync::Arc;
use parking_lot::Mutex;

use super::client::RedisConfig;

#[derive(Clone)]
pub struct RedisConnectionPool {
    client: Arc<Client>,
    pool: Arc<Mutex<Vec<Connection>>>,
    max_size: usize,
}

impl RedisConnectionPool {
    pub fn new(config: RedisConfig, max_size: usize) -> Result<Self, redis::RedisError> {
        let client = Client::open(config.to_url())?;
        Ok(Self {
            client: Arc::new(client),
            pool: Arc::new(Mutex::new(Vec::with_capacity(max_size))),
            max_size,
        })
    }

    pub fn get(&self) -> Result<PooledConnection, redis::RedisError> {
        let conn = {
            let mut pool = self.pool.lock();
            pool.pop()
        };
        
        match conn {
            Some(c) => Ok(PooledConnection {
                conn: Some(c),
                return_to: Arc::clone(&self.pool),
                max_size: self.max_size,
            }),
            None => {
                let c = self.client.get_connection()?;
                Ok(PooledConnection {
                    conn: Some(c),
                    return_to: Arc::clone(&self.pool),
                    max_size: self.max_size,
                })
            }
        }
    }
}

pub struct PooledConnection {
    conn: Option<Connection>,
    return_to: Arc<Mutex<Vec<Connection>>>,
    max_size: usize,
}

impl std::ops::Deref for PooledConnection {
    type Target = Connection;

    fn deref(&self) -> &Self::Target {
        self.conn.as_ref().unwrap()
    }
}

impl std::ops::DerefMut for PooledConnection {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.conn.as_mut().unwrap()
    }
}

impl Drop for PooledConnection {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            let mut pool = self.return_to.lock();
            if pool.len() < self.max_size {
                pool.push(conn);
            }
        }
    }
}
