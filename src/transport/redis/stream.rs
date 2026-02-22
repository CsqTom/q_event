use redis::Connection;
use std::collections::HashMap;

pub struct RedisStream<'a> {
    conn: &'a mut Connection,
}

impl<'a> RedisStream<'a> {
    pub fn new(conn: &'a mut Connection) -> Self {
        Self { conn }
    }

    pub fn xgroup_create(
        &mut self,
        stream: &str,
        group: &str,
        start_id: &str,
    ) -> Result<(), redis::RedisError> {
        let result: Result<String, _> = redis::cmd("XGROUP")
            .arg("CREATE")
            .arg(stream)
            .arg(group)
            .arg(start_id)
            .arg("MKSTREAM")
            .query(self.conn);
        
        match result {
            Ok(_) => Ok(()),
            Err(e) => {
                let err_str = e.to_string();
                if err_str.contains("BUSYGROUP") {
                    Ok(())
                } else {
                    Err(e)
                }
            }
        }
    }

    pub fn xreadgroup(
        &mut self,
        group: &str,
        consumer: &str,
        streams: &[&str],
        count: usize,
        block_ms: usize,
    ) -> Result<Vec<(String, String, HashMap<Vec<u8>, Vec<u8>>)>, redis::RedisError> {
        let mut cmd = redis::cmd("XREADGROUP");
        cmd.arg("GROUP").arg(group).arg(consumer);
        
        if count > 0 {
            cmd.arg("COUNT").arg(count);
        }
        
        if block_ms > 0 {
            cmd.arg("BLOCK").arg(block_ms);
        }
        
        cmd.arg("STREAMS");
        for stream in streams {
            cmd.arg(stream);
        }
        for _ in streams {
            cmd.arg(">");
        }
        
        let result: Option<Vec<(String, Vec<(String, HashMap<Vec<u8>, Vec<u8>>)>)>> = 
            cmd.query(self.conn)?;
        
        Ok(result
            .unwrap_or_default()
            .into_iter()
            .flat_map(|(stream, messages)| {
                messages.into_iter().map(move |(id, data)| {
                    (stream.clone(), id, data)
                })
            })
            .collect())
    }

    pub fn xack(&mut self, stream: &str, group: &str, id: &str) -> Result<(), redis::RedisError> {
        redis::cmd("XACK")
            .arg(stream)
            .arg(group)
            .arg(id)
            .query(self.conn)
    }

    pub fn xdel(&mut self, stream: &str, id: &str) -> Result<(), redis::RedisError> {
        redis::cmd("XDEL")
            .arg(stream)
            .arg(id)
            .query(self.conn)
    }
}
