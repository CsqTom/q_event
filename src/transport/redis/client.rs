use redis::{Client, Connection};
use std::sync::Arc;
use parking_lot::Mutex;

#[derive(Debug, Clone)]
pub struct RedisConfig {
    pub host: String,
    pub port: u16,
    pub db: i64,
}

impl Default for RedisConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 6379,
            db: 0,
        }
    }
}

impl RedisConfig {
    pub fn to_url(&self) -> String {
        format!("redis://{}:{}/{}", self.host, self.port, self.db)
    }
}

#[derive(Clone)]
pub struct RedisClient {
    client: Arc<Client>,
    connection: Arc<Mutex<Option<Connection>>>,
}

impl RedisClient {
    pub fn new(config: RedisConfig) -> Result<Self, redis::RedisError> {
        let client = Client::open(config.to_url())?;
        Ok(Self {
            client: Arc::new(client),
            connection: Arc::new(Mutex::new(None)),
        })
    }

    pub fn get_connection(&self) -> Result<Connection, redis::RedisError> {
        self.client.get_connection()
    }

    pub fn ping(&self) -> Result<(), redis::RedisError> {
        let mut conn = self.get_connection()?;
        redis::cmd("PING").query(&mut conn)
    }

    pub fn publish(&self, channel: &str, data: &[u8]) -> Result<(), redis::RedisError> {
        let mut conn = self.get_connection()?;
        redis::cmd("PUBLISH")
            .arg(channel)
            .arg(data)
            .query(&mut conn)
    }

    pub fn xadd(&self, stream: &str, data: &[u8]) -> Result<String, redis::RedisError> {
        let mut conn = self.get_connection()?;
        let result: String = redis::cmd("XADD")
            .arg(stream)
            .arg("*")
            .arg("payload")
            .arg(data)
            .query(&mut conn)?;
        Ok(result)
    }

    pub fn blpop(&self, key: &str, timeout: usize) -> Result<Option<Vec<u8>>, redis::RedisError> {
        let mut conn = self.get_connection()?;
        let result: Option<(String, Vec<u8>)> = redis::cmd("BLPOP")
            .arg(key)
            .arg(timeout)
            .query(&mut conn)?;
        Ok(result.map(|(_, v)| v))
    }

    pub fn rpush(&self, key: &str, data: &[u8]) -> Result<(), redis::RedisError> {
        let mut conn = self.get_connection()?;
        redis::cmd("RPUSH").arg(key).arg(data).query(&mut conn)
    }

    pub fn expire(&self, key: &str, seconds: i64) -> Result<(), redis::RedisError> {
        let mut conn = self.get_connection()?;
        redis::cmd("EXPIRE").arg(key).arg(seconds).query(&mut conn)
    }

    pub fn delete(&self, key: &str) -> Result<(), redis::RedisError> {
        let mut conn = self.get_connection()?;
        redis::cmd("DEL").arg(key).query(&mut conn)
    }
}
