// src/consumer.rs
use crate::config::{ConsumerOptions, QueueConfig};
use crate::message::{Message, ReceivedMessage};
use anyhow::Result;
use redis::{Client, Commands};
use redis::streams::{StreamReadOptions, StreamReadReply};

/// 消息消费者结构体
pub struct Consumer {
    /// Redis 客户端实例
    client: Client,
    /// 队列配置
    config: QueueConfig,
}

impl Consumer {
    /// 创建新消费者
    /// # 参数
    /// - client: Redis 客户端
    /// - config: 队列配置
    pub fn new(client: Client, config: QueueConfig) -> Self {
        Self { client, config }
    }

    /// 从 Stream 读取消息（核心方法）
    /// # 参数
    /// - options: 消费选项（阻塞时间/数量等）
    /// # 返回值
    /// Result<Vec<ReceivedMessage>>：成功返回消息集合
    pub fn read_messages(&self, options: &ConsumerOptions) -> Result<Vec<ReceivedMessage>> {
        // 获取 Redis 连接
        let mut con = self.client.get_connection()?;
        
        // 构建读取选项
        let mut opts = StreamReadOptions::default()
            .group(&self.config.group_name, &self.config.consumer_name)
            .count(options.count);  // 设置每次读取数量

        // 设置阻塞时间（0 表示非阻塞）
        if options.block_ms > 0 {
            opts = opts.block(options.block_ms);
        }
        
        // 执行 XREADGROUP 命令：
        // 格式：XREADGROUP GROUP <group> <consumer> [BLOCK ms] [COUNT n] STREAMS <stream> >
        let results: StreamReadReply = con.xread_options(
            &[&self.config.stream_name], // 监听的 Stream
            &[">"], // ">" 表示只消费新消息
            &opts
        )?;
        
        let mut messages = Vec::new();
        
        // 解析返回结果
        for stream_key in results.keys {
            for stream_id in stream_key.ids {
                let message_id = stream_id.id.clone();
                
                // 将 Redis 数据转换为 Message 结构
                if let Some(message) = Message::from_redis_map(&stream_id.map) {
                    println!("📨 [Consumer:{}] 收到消息 [{}]: {}", 
                        self.config.consumer_name, message_id, message.content);
                    
                    // 构建接收消息结构
                    let received = ReceivedMessage::new(message_id.clone(), message);
                    messages.push(received);
                    
                    // 自动确认模式处理
                    if options.auto_ack {
                        self.acknowledge(&message_id)?;
                    }
                }
            }
        }
        
        Ok(messages)
    }

    /// 消息确认（ACK）方法
    /// # 参数
    /// - message_id: 需要确认的消息 ID
    /// # 原理
    /// 使用 XACK 命令将消息标记为已处理，从 PENDING 列表移除
    pub fn acknowledge(&self, message_id: &str) -> Result<()> {
        let mut con = self.client.get_connection()?;
        
        // 执行 XACK 命令：
        // 格式：XACK stream group id1 [id2...]
        let acked: i32 = con.xack(
            &self.config.stream_name,
            &self.config.group_name,
            &[message_id]
        )?;
        
        if acked > 0 {
            println!("✔️  [Consumer:{}] 消息已确认: {}", 
                self.config.consumer_name, message_id);
        }
        
        Ok(())
    }

    /// 持续监听消息（阻塞模式）
    /// # 参数
    /// - options: 消费选项
    /// - handler: 消息处理闭包（实现 FnMut 特征）
    /// # 说明
    /// 使用闭包作为回调函数，实现业务逻辑与消费逻辑的解耦
    pub fn consume_blocking<F>(&self, options: ConsumerOptions, mut handler: F) -> Result<()>
    where
        F: FnMut(ReceivedMessage) -> Result<()>, // 闭包类型约束
    {
        println!("🔄 [Consumer:{}] 开始监听 Stream: {}", 
            self.config.consumer_name, self.config.stream_name);
        
        // 持续监听循环
        loop {
            let messages = self.read_messages(&options)?;
            
            for msg in messages {
                let message_id = msg.stream_id.clone();
                
                // 调用处理闭包
                if let Err(e) = handler(msg) {
                    eprintln!("❌ 处理消息失败 [{}]: {}", message_id, e);
                    continue; // 继续处理下条消息
                }
                
                // 非自动确认模式需要手动 ACK
                if !options.auto_ack {
                    self.acknowledge(&message_id)?;
                }
            }
        }
    }
}
