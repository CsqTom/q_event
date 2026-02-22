use super::config::ZmqConfig;
use std::time::Duration;
use tokio::task;
use zmq::{Context, POLLIN, PUSH, REQ};

#[derive(Debug)]
pub enum AsyncZmqError {
    SocketCreation(String),
    Connection(String),
    Send(String),
    Receive(String),
    Timeout(String),
}

impl std::fmt::Display for AsyncZmqError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AsyncZmqError::SocketCreation(msg) => write!(f, "Socket creation failed: {}", msg),
            AsyncZmqError::Connection(msg) => write!(f, "Connection failed: {}", msg),
            AsyncZmqError::Send(msg) => write!(f, "Send failed: {}", msg),
            AsyncZmqError::Receive(msg) => write!(f, "Receive failed: {}", msg),
            AsyncZmqError::Timeout(msg) => write!(f, "Timeout: {}", msg),
        }
    }
}

impl std::error::Error for AsyncZmqError {}

#[derive(Clone)]
pub struct AsyncZmqClient {
    config: ZmqConfig,
}

impl AsyncZmqClient {
    pub fn new(config: ZmqConfig) -> Result<Self, AsyncZmqError> {
        Ok(Self { config })
    }

    pub async fn publish(&self, data: Vec<u8>) -> Result<(), AsyncZmqError> {
        let config = self.config.clone();
        
        task::spawn_blocking(move || {
            let context = Context::new();
            let socket = context.socket(PUSH)
                .map_err(|e| AsyncZmqError::SocketCreation(e.to_string()))?;
            
            socket.set_linger(0)
                .map_err(|e| AsyncZmqError::SocketCreation(e.to_string()))?;
            socket.connect(&config.event_endpoint)
                .map_err(|e| AsyncZmqError::Connection(e.to_string()))?;
            
            socket.send(&data, 0)
                .map_err(|e| AsyncZmqError::Send(e.to_string()))
        })
        .await
        .map_err(|e| AsyncZmqError::Send(e.to_string()))?
    }

    pub async fn rpc_call(&self, data: Vec<u8>, timeout_ms: u64) -> Result<Vec<u8>, AsyncZmqError> {
        let config = self.config.clone();
        
        task::spawn_blocking(move || {
            let context = Context::new();
            let socket = context.socket(REQ)
                .map_err(|e| AsyncZmqError::SocketCreation(e.to_string()))?;
            
            socket.set_linger(0)
                .map_err(|e| AsyncZmqError::SocketCreation(e.to_string()))?;
            socket.connect(&config.rpc_endpoint)
                .map_err(|e| AsyncZmqError::Connection(e.to_string()))?;
            
            socket.send(&data, 0)
                .map_err(|e| AsyncZmqError::Send(e.to_string()))?;
            
            let mut poll_items = [socket.as_poll_item(POLLIN)];
            let poll_result = zmq::poll(&mut poll_items, Duration::from_millis(timeout_ms).as_millis() as i64)
                .map_err(|e| AsyncZmqError::Receive(e.to_string()))?;
            
            if poll_result == 0 {
                return Err(AsyncZmqError::Timeout(format!("RPC call timed out after {}ms", timeout_ms)));
            }
            
            let mut msg = zmq::Message::new();
            socket.recv(&mut msg, 0)
                .map_err(|e| AsyncZmqError::Receive(e.to_string()))?;
            
            Ok(msg.to_vec())
        })
        .await
        .map_err(|e| AsyncZmqError::Receive(e.to_string()))?
    }

    pub fn config(&self) -> &ZmqConfig {
        &self.config
    }
}
