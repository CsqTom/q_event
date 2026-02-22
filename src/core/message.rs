use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum MessageType {
    Event,
    Rpc,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Message {
    pub event_type: String,
    pub data: Vec<u8>,
    pub need_response: bool,
    pub request_id: Option<String>,
    pub reply_to: Option<String>,
    pub timestamp: Option<f64>,
    pub timeout: Option<f64>,
}

impl Message {
    pub fn new_event(event_type: String, data: Vec<u8>) -> Self {
        Self {
            event_type,
            data,
            need_response: false,
            request_id: None,
            reply_to: None,
            timestamp: None,
            timeout: None,
        }
    }

    pub fn new_rpc(
        event_type: String,
        data: Vec<u8>,
        request_id: String,
        reply_to: String,
        timeout: f64,
    ) -> Self {
        Self {
            event_type,
            data,
            need_response: true,
            request_id: Some(request_id),
            reply_to: Some(reply_to),
            timestamp: Some(chrono_timestamp()),
            timeout: Some(timeout),
        }
    }
}

fn chrono_timestamp() -> f64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Response {
    pub request_id: Option<String>,
    pub data: Option<Vec<u8>>,
    pub error: Option<String>,
}

impl Response {
    pub fn success(request_id: String, data: Vec<u8>) -> Self {
        Self {
            request_id: Some(request_id),
            data: Some(data),
            error: None,
        }
    }

    pub fn error(request_id: String, error: String) -> Self {
        Self {
            request_id: Some(request_id),
            data: None,
            error: Some(error),
        }
    }
}
