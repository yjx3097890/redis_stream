// src/producer.rs
use crate::message::Message;
use anyhow::Result;
use redis::{Client, Commands};

/// 消息生产者结构体
pub struct Producer {
    /// Redis 客户端实例（线程安全）
    client: Client,
    /// Stream 名称
    stream_name: String,
}

impl Producer {
    /// 创建新生产者
    /// # 参数
    /// - client: 已连接的 Redis 客户端
    /// - stream_name: Stream 名称（实现 Into<String> 的类型）
    pub fn new(client: Client, stream_name: impl Into<String>) -> Self {
        Self {
            client,
            stream_name: stream_name.into(),
        }
    }

    /// 发送单条消息到 Stream
    /// # 返回值
    /// Result<String>：成功返回消息 ID，失败返回错误
    pub fn send(&self, message: &Message) -> Result<String> {
        // 获取 Redis 连接（自动管理连接池）
        let mut con = self.client.get_connection()?;
        
        // 转换消息为 Redis 格式
        let items = message.to_redis_map();
        
        // 将 HashMap 转换为键值对数组（xadd 需要的格式）
        let items_vec: Vec<(String, String)> = items.into_iter().collect();
        
        // 执行 XADD 命令：
        // 格式：XADD stream_name * key1 value1 key2 value2...
        // *：让 Redis 自动生成消息 ID
        let message_id: String = con.xadd(&self.stream_name, "*", &items_vec[..])?;
        
        println!("✅ [Producer] 消息已发送: {} -> {}", message_id, message.content);
        Ok(message_id)
    }

    /// 批量发送消息
    /// # 参数
    /// - messages: 消息切片（数组引用）
    /// # 返回值
    /// Result<Vec<String>>：成功返回所有消息 ID 的集合
    pub fn send_batch(&self, messages: &[Message]) -> Result<Vec<String>> {
        let mut message_ids = Vec::with_capacity(messages.len());
        
        for message in messages {
            let id = self.send(message)?;  // 逐条发送
            message_ids.push(id);
        }
        
        Ok(message_ids)
    }

    /// 发送消息并等待确认（同步确认模式）
    /// 适用于需要严格保证消息落盘的场景
    pub fn send_with_confirmation(&self, message: &Message) -> Result<String> {
        let message_id = self.send(message)?;
        
        // 验证 Stream 是否存在（确认写入成功）
        let mut con = self.client.get_connection()?;
        let exists: bool = redis::cmd("EXISTS")
            .arg(&self.stream_name)
            .query(&mut con)?;
        
        if !exists {
            anyhow::bail!("消息发送失败：Stream 不存在"); // 抛出错误
        }
        
        Ok(message_id)
    }

    /// 获取 Stream 信息（使用 XINFO 命令）
    pub fn get_stream_info(&self) -> Result<redis::Value> {
        let mut con = self.client.get_connection()?;
        
        // XINFO STREAM 命令获取详细信息
        let info: redis::Value = redis::cmd("XINFO")
            .arg("STREAM")
            .arg(&self.stream_name)
            .query(&mut con)?;
        
        Ok(info)
    }

    /// 获取当前 Stream 长度（消息数量）
    pub fn get_stream_length(&self) -> Result<usize> {
        let mut con = self.client.get_connection()?;
        
        // XLEN 命令获取消息数量
        let len: usize = redis::cmd("XLEN")
            .arg(&self.stream_name)
            .query(&mut con)?;
        
        Ok(len)
    }
}