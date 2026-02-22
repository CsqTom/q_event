use super::config::ZmqConfig;
use std::time::Duration;
use zmq::{Context, POLLIN, PUSH, REQ};

#[derive(Debug)]
pub enum ZmqError {
    SocketCreation(String),
    Connection(String),
    Send(String),
    Receive(String),
    Timeout(String),
}

impl std::fmt::Display for ZmqError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ZmqError::SocketCreation(msg) => write!(f, "Socket creation failed: {}", msg),
            ZmqError::Connection(msg) => write!(f, "Connection failed: {}", msg),
            ZmqError::Send(msg) => write!(f, "Send failed: {}", msg),
            ZmqError::Receive(msg) => write!(f, "Receive failed: {}", msg),
            ZmqError::Timeout(msg) => write!(f, "Timeout: {}", msg),
        }
    }
}

impl std::error::Error for ZmqError {}

#[derive(Clone)]
pub struct ZmqClient {
    config: ZmqConfig,
}

impl ZmqClient {
    pub fn new(config: ZmqConfig) -> Result<Self, ZmqError> {
        Ok(Self { config })
    }

    pub fn publish(&self, data: &[u8]) -> Result<(), ZmqError> {
        let context = Context::new();
        let socket = context.socket(PUSH)
            .map_err(|e| ZmqError::SocketCreation(e.to_string()))?;
        
        socket.set_linger(0)
            .map_err(|e| ZmqError::SocketCreation(e.to_string()))?;
        socket.connect(&self.config.event_endpoint)
            .map_err(|e| ZmqError::Connection(e.to_string()))?;
        
        socket.send(data, 0)
            .map_err(|e| ZmqError::Send(e.to_string()))
    }

    pub fn rpc_call(&self, data: &[u8], timeout_ms: u64) -> Result<Vec<u8>, ZmqError> {
        let context = Context::new();
        let socket = context.socket(REQ)
            .map_err(|e| ZmqError::SocketCreation(e.to_string()))?;
        
        socket.set_linger(0)
            .map_err(|e| ZmqError::SocketCreation(e.to_string()))?;
        socket.connect(&self.config.rpc_endpoint)
            .map_err(|e| ZmqError::Connection(e.to_string()))?;
        
        socket.send(data, 0)
            .map_err(|e| ZmqError::Send(e.to_string()))?;
        
        let mut poll_items = [socket.as_poll_item(POLLIN)];
        let poll_result = zmq::poll(&mut poll_items, Duration::from_millis(timeout_ms).as_millis() as i64)
            .map_err(|e| ZmqError::Receive(e.to_string()))?;
        
        if poll_result == 0 {
            return Err(ZmqError::Timeout(format!("RPC call timed out after {}ms", timeout_ms)));
        }
        
        let mut msg = zmq::Message::new();
        socket.recv(&mut msg, 0)
            .map_err(|e| ZmqError::Receive(e.to_string()))?;
        
        Ok(msg.to_vec())
    }

    pub fn config(&self) -> &ZmqConfig {
        &self.config
    }
}
