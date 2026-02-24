use super::config::ZmqConfig;
use std::cell::RefCell;
use std::sync::Arc;
use std::time::Duration;
use zmq::{Context, POLLIN, PUSH, REQ, Socket};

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

thread_local! {
    static CONTEXT: Arc<Context> = Arc::new(Context::new());
    static PUSH_SOCKETS: RefCell<std::collections::HashMap<String, Socket>> = RefCell::new(std::collections::HashMap::new());
    static REQ_SOCKETS: RefCell<std::collections::HashMap<String, Socket>> = RefCell::new(std::collections::HashMap::new());
}

#[derive(Clone)]
pub struct ZmqClient {
    config: ZmqConfig,
}

impl ZmqClient {
    pub fn new(config: ZmqConfig) -> Result<Self, ZmqError> {
        Ok(Self { config })
    }

    fn with_push_socket<F, R>(&self, f: F) -> Result<R, ZmqError>
    where
        F: FnOnce(&Socket) -> Result<R, ZmqError>,
    {
        let endpoint = self.config.event_endpoint.clone();
        
        PUSH_SOCKETS.with(|sockets| {
            let mut sockets_ref = sockets.borrow_mut();
            if !sockets_ref.contains_key(&endpoint) {
                let socket = CONTEXT.with(|ctx| {
                    ctx.socket(PUSH)
                        .map_err(|e| ZmqError::SocketCreation(e.to_string()))
                })?;
                
                socket.set_linger(0)
                    .map_err(|e| ZmqError::SocketCreation(e.to_string()))?;
                socket.set_sndhwm(10000)
                    .map_err(|e| ZmqError::SocketCreation(e.to_string()))?;
                socket.connect(&endpoint)
                    .map_err(|e| ZmqError::Connection(e.to_string()))?;
                
                sockets_ref.insert(endpoint.clone(), socket);
            }
            
            let socket = sockets_ref.get(&endpoint).unwrap();
            f(socket)
        })
    }

    fn with_req_socket<F, R>(&self, f: F) -> Result<R, ZmqError>
    where
        F: FnOnce(&Socket) -> Result<R, ZmqError>,
    {
        let endpoint = self.config.rpc_endpoint.clone();
        
        REQ_SOCKETS.with(|sockets| {
            let mut sockets_ref = sockets.borrow_mut();
            if !sockets_ref.contains_key(&endpoint) {
                let socket = CONTEXT.with(|ctx| {
                    ctx.socket(REQ)
                        .map_err(|e| ZmqError::SocketCreation(e.to_string()))
                })?;
                
                socket.set_linger(0)
                    .map_err(|e| ZmqError::SocketCreation(e.to_string()))?;
                socket.set_sndhwm(10000)
                    .map_err(|e| ZmqError::SocketCreation(e.to_string()))?;
                socket.set_rcvhwm(10000)
                    .map_err(|e| ZmqError::SocketCreation(e.to_string()))?;
                socket.connect(&endpoint)
                    .map_err(|e| ZmqError::Connection(e.to_string()))?;
                
                sockets_ref.insert(endpoint.clone(), socket);
            }
            
            let socket = sockets_ref.get(&endpoint).unwrap();
            f(socket)
        })
    }

    pub fn publish(&self, data: &[u8]) -> Result<(), ZmqError> {
        self.with_push_socket(|socket| {
            socket.send(data, 0)
                .map_err(|e| ZmqError::Send(e.to_string()))
        })
    }

    pub fn rpc_call(&self, data: &[u8], timeout_ms: u64) -> Result<Vec<u8>, ZmqError> {
        self.with_req_socket(|socket| {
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
        })
    }

    pub fn config(&self) -> &ZmqConfig {
        &self.config
    }
}
