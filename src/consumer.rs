// src/consumer.rs
use crate::config::{ConsumerOptions, QueueConfig};
use crate::message::{Message, ReceivedMessage};
use crate::retry_scheduler::RetryScheduler;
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
        self.read_messages_with_delay(options)
    }

    /// 从 Stream 读取消息（支持延迟消息过滤）
    /// # 参数
    /// - options: 消费选项（阻塞时间/数量等）
    /// # 返回值
    /// Result<Vec<ReceivedMessage>>：成功返回消息集合，过滤掉未到达执行时间的消息
    pub fn read_messages_with_delay(&self, options: &ConsumerOptions) -> Result<Vec<ReceivedMessage>> {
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
        // 当第一次调用 XREADGROUP 时，Redis 会自动注册该消费者
        let results: StreamReadReply = con.xread_options(
            &[&self.config.stream_name], // 监听的 Stream
            &[">"], // ">" 表示只消费新消息
            &opts
        )?;
        
        let mut messages = Vec::new();
        let current_time = chrono::Utc::now().timestamp();
        
        // 解析返回结果
        for stream_key in results.keys {
            for stream_id in stream_key.ids {
                let message_id = stream_id.id.clone();
                
                // 将 Redis 数据转换为 Message 结构
                if let Some(mut message) = Message::from_redis_map(&stream_id.map) {
                    // 检查消息是否到达执行时间
                    if !message.is_ready_to_execute() {
                        let execute_time_str = message.execute_at
                            .map(|ts| chrono::DateTime::from_timestamp(ts, 0)
                                .map(|dt| dt.format("%Y-%m-%d %H:%M:%S").to_string())
                                .unwrap_or_else(|| format!("无效时间戳: {}", ts)))
                            .unwrap_or_else(|| "未设置".to_string());
                        println!("⏰ [Consumer:{}] 消息 [{}] 未到达执行时间: {}，放回队列", 
                            self.config.consumer_name, message_id, execute_time_str);
                        
                        // 将消息放回队列：先确认（从 pending 移除），再重新添加
                        self.acknowledge(&message_id)?;
                        
                        // 重新添加到队列
                        let items = message.to_redis_map();
                        let items_vec: Vec<(String, String)> = items.into_iter().collect();
                        let _new_id: String = con.xadd(&self.config.stream_name, "*", &items_vec[..])?;
                        
                        continue;
                    }
                    
                    // 记录处理开始时间（用于超时检测）
                    message.processing_started_at = Some(current_time);
                    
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

    /// 读取待处理消息（已读取但未确认的消息）
    /// # 说明
    /// 使用 "0" 作为起始 ID，读取当前消费者的所有待处理消息
    /// 适用场景：
    /// - 消费者重启后重新处理未完成的消息
    /// - 处理失败的消息重试
    /// # 参数
    /// - options: 消费选项
    pub fn read_pending_messages(&self, options: &ConsumerOptions) -> Result<Vec<ReceivedMessage>> {
        let mut con = self.client.get_connection()?;
        
        // 构建读取选项
        let mut opts = StreamReadOptions::default()
            .group(&self.config.group_name, &self.config.consumer_name)
            .count(options.count);

        if options.block_ms > 0 {
            opts = opts.block(options.block_ms);
        }
        
        // 使用 "0" 读取待处理消息
        // 格式：XREADGROUP GROUP <group> <consumer> STREAMS <stream> 0
        let results: StreamReadReply = con.xread_options(
            &[&self.config.stream_name],
            &["0"], // "0" 表示读取该消费者的待处理消息
            &opts
        )?;
        
        let mut messages = Vec::new();
        
        for stream_key in results.keys {
            for stream_id in stream_key.ids {
                let message_id = stream_id.id.clone();
                
                if let Some(message) = Message::from_redis_map(&stream_id.map) {
                    println!("🔄 [Consumer:{}] 重新读取待处理消息 [{}]: {}", 
                        self.config.consumer_name, message_id, message.content);
                    
                    let received = ReceivedMessage::new(message_id.clone(), message);
                    messages.push(received);
                    
                    if options.auto_ack {
                        self.acknowledge(&message_id)?;
                    }
                }
            }
        }
        
        Ok(messages)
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

    /// 持续监听消息（异步模式）
    /// # 参数
    /// - options: 消费选项
    /// - handler: 异步消息处理闭包
    /// # 说明
    /// 使用异步闭包作为回调函数，支持异步业务逻辑
    /// 注意：虽然处理器是异步的，但 Redis 读取操作仍然是同步的
    pub async fn consume_blocking_async<F, Fut>(&self, options: ConsumerOptions, mut handler: F) -> Result<()>
    where
        F: FnMut(ReceivedMessage) -> Fut,
        Fut: std::future::Future<Output = Result<()>>,
    {
        println!("🔄 [Consumer:{}] 开始监听 Stream (异步模式): {}", 
            self.config.consumer_name, self.config.stream_name);
        
        // 持续监听循环
        loop {
            let messages = self.read_messages(&options)?;
            
            for msg in messages {
                let message_id = msg.stream_id.clone();
                
                // 调用异步处理闭包
                if let Err(e) = handler(msg).await {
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

    /// 检查消息是否超时
    /// # 参数
    /// - message: 接收到的消息
    /// # 返回值
    /// Result<bool>：true 表示超时，false 表示未超时
    /// # 说明
    /// 检查消息处理时间是否超过配置的超时时间
    pub fn check_timeout(&self, message: &ReceivedMessage) -> Result<bool> {
        Ok(message.message.is_timeout())
    }

    /// 处理消息失败
    /// # 参数
    /// - message: 失败的消息
    /// - error: 失败原因
    /// # 说明
    /// 此方法会：
    /// 1. 记录失败到重试历史
    /// 2. 检查是否可以重试
    /// 3. 如果可以重试，调度重试
    /// 4. 如果不能重试，移至死信队列
    pub fn handle_failure(&self, message: &ReceivedMessage, error: String) -> Result<()> {
        let mut msg = message.message.clone();
        
        // 记录重试失败
        msg.record_retry_failure(error.clone());
        
        println!("⚠️  [Consumer:{}] 消息处理失败 [{}]: {} (重试次数: {})", 
            self.config.consumer_name, message.stream_id, error, msg.retry_count);
        
        // 检查是否可以重试
        if msg.can_retry() {
            // 调度重试
            let scheduler = RetryScheduler::new(
                self.client.clone(),
                self.config.stream_name.clone()
            );
            
            let new_message_id = scheduler.schedule_retry(&mut msg)?;
            
            println!("🔄 [Consumer:{}] 消息已调度重试 [{}] -> [{}] (重试次数: {}/{})", 
                self.config.consumer_name, 
                message.stream_id, 
                new_message_id,
                msg.retry_count,
                msg.retry_config.as_ref().map(|c| c.max_retries).unwrap_or(0));
            
            // 确认原消息（从 pending 列表移除）
            self.acknowledge(&message.stream_id)?;
        } else {
            // 移至死信队列
            self.move_to_dlq(message)?;
            
            println!("💀 [Consumer:{}] 消息已移至死信队列 [{}] (达到最大重试次数)", 
                self.config.consumer_name, message.stream_id);
            
            // 确认原消息（从 pending 列表移除）
            self.acknowledge(&message.stream_id)?;
        }
        
        Ok(())
    }

    /// 将消息移至死信队列
    /// # 参数
    /// - message: 需要移至死信队列的消息
    /// # 说明
    /// 将消息添加到死信队列 Stream，保留所有原始字段，并添加死信队列相关字段
    pub fn move_to_dlq(&self, message: &ReceivedMessage) -> Result<()> {
        let mut con = self.client.get_connection()?;
        
        // 构建死信队列 Stream 名称
        let dlq_stream_name = format!("{}:dlq", self.config.stream_name);
        
        // 获取消息的 Redis map
        let mut items = message.message.to_redis_map();
        
        // 添加死信队列相关字段
        let current_time = chrono::Utc::now().timestamp();
        items.insert("dlq_timestamp".to_string(), current_time.to_string());
        items.insert("final_error".to_string(), "max retries exceeded".to_string());
        items.insert("original_stream_id".to_string(), message.stream_id.clone());
        
        // 转换为 Vec
        let items_vec: Vec<(String, String)> = items.into_iter().collect();
        
        // 添加到死信队列
        let _dlq_message_id: String = con.xadd(&dlq_stream_name, "*", &items_vec[..])?;
        
        Ok(())
    }

    /// 持续监听消息（带重试支持）
    /// # 参数
    /// - options: 消费选项
    /// - handler: 消息处理闭包（实现 FnMut 特征）
    /// # 说明
    /// 此方法集成了延迟消息过滤、超时检测和自动重试功能：
    /// 1. 在消息处理前检查超时
    /// 2. 在消息处理失败时自动调用 handle_failure()
    /// 3. 支持延迟消息和重试消息的组合场景
    pub fn consume_with_retry<F>(&self, options: ConsumerOptions, mut handler: F) -> Result<()>
    where
        F: FnMut(ReceivedMessage) -> Result<()>,
    {
        println!("🔄 [Consumer:{}] 开始监听 Stream (带重试支持): {}", 
            self.config.consumer_name, self.config.stream_name);
        
        // 持续监听循环
        loop {
            let messages = self.read_messages(&options)?;
            
            for msg in messages {
                let message_id = msg.stream_id.clone();
                
                // 1. 检查消息是否超时
                if self.check_timeout(&msg)? {
                    println!("⏱️  [Consumer:{}] 消息超时 [{}]", 
                        self.config.consumer_name, message_id);
                    
                    // 将超时视为处理失败
                    self.handle_failure(&msg, "processing timeout".to_string())?;
                    continue;
                }
                
                // 2. 调用处理闭包
                match handler(msg.clone()) {
                    Ok(_) => {
                        // 处理成功，确认消息
                        if !options.auto_ack {
                            self.acknowledge(&message_id)?;
                        }
                    }
                    Err(e) => {
                        // 处理失败，调用失败处理逻辑
                        println!("❌ [Consumer:{}] 处理消息失败 [{}]: {}", 
                            self.config.consumer_name, message_id, e);
                        
                        self.handle_failure(&msg, e.to_string())?;
                    }
                }
            }
        }
    }
}


#[cfg(test)]
mod tests {
    use crate::message::{Message, RetryConfig};
    use proptest::prelude::*;

    // 辅助函数：创建测试用的 ReceivedMessage
    fn create_test_message(id: &str, content: &str, execute_at: Option<i64>) -> Message {
        let mut msg = Message::new(id, content);
        msg.execute_at = execute_at;
        msg
    }

    // 生成 RetryConfig 的策略
    fn retry_config_strategy() -> impl Strategy<Value = RetryConfig> {
        (
            1u32..10,           // max_retries (至少1次重试)
            1u64..60,           // initial_delay
            1.0f64..5.0,        // backoff_multiplier
            prop::option::of(1u64..3600), // timeout
        )
            .prop_map(|(max_retries, initial_delay, backoff_multiplier, timeout)| {
                RetryConfig {
                    max_retries,
                    initial_delay,
                    backoff_multiplier,
                    timeout,
                }
            })
    }

    // 属性 2：消息过滤正确性
    // Feature: delayed-retry-mechanism, Property 2: 消息过滤正确性
    // Validates: Requirements 1.3, 1.4
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]
        
        #[test]
        fn test_message_filtering_correctness(
            // 生成一组消息，每个消息有随机的 execute_at
            messages in prop::collection::vec(
                (
                    "[a-z]{5,10}",  // id
                    ".*",           // content
                    prop::option::of(-86400i64..86400i64), // execute_at 相对于当前时间的偏移
                ),
                1..20
            )
        ) {
            let current_time = chrono::Utc::now().timestamp();
            
            // 创建消息列表
            let mut test_messages = Vec::new();
            for (id, content, offset) in messages {
                let execute_at = offset.map(|o| current_time + o);
                let msg = create_test_message(&id, &content, execute_at);
                test_messages.push(msg);
            }
            
            // 过滤消息：只保留已到达执行时间的消息
            let filtered: Vec<_> = test_messages.iter()
                .filter(|msg| msg.is_ready_to_execute())
                .collect();
            
            // 验证过滤结果
            for msg in &filtered {
                // 所有过滤后的消息都应该满足：
                // execute_at 为 None 或 execute_at <= current_time
                match msg.execute_at {
                    None => {
                        // execute_at 为 None 的消息应该被包含
                        prop_assert!(true);
                    }
                    Some(execute_time) => {
                        // execute_at <= current_time 的消息应该被包含
                        prop_assert!(execute_time <= current_time,
                            "Filtered message has execute_at={} > current_time={}",
                            execute_time, current_time);
                    }
                }
            }
            
            // 验证被过滤掉的消息
            let filtered_out: Vec<_> = test_messages.iter()
                .filter(|msg| !msg.is_ready_to_execute())
                .collect();
            
            for msg in &filtered_out {
                // 所有被过滤掉的消息都应该有 execute_at > current_time
                match msg.execute_at {
                    None => {
                        return Err(TestCaseError::fail(
                            "Message with execute_at=None should not be filtered out"
                        ));
                    }
                    Some(execute_time) => {
                        prop_assert!(execute_time > current_time,
                            "Filtered out message has execute_at={} <= current_time={}",
                            execute_time, current_time);
                    }
                }
            }
            
            // 验证总数一致性
            prop_assert_eq!(
                filtered.len() + filtered_out.len(),
                test_messages.len(),
                "Total count mismatch"
            );
        }
    }

    // 属性 13：延迟和重试组合独立性
    // Feature: delayed-retry-mechanism, Property 13: 延迟和重试组合独立性
    // Validates: Requirements 1.6
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]
        
        #[test]
        fn test_delay_and_retry_independence(
            initial_delay_seconds in 1u64..3600,  // 初始延迟：1秒到1小时
            retry_config in retry_config_strategy(),
        ) {
            let creation_time = chrono::Utc::now().timestamp();
            
            // 创建同时设置了初始延迟和重试配置的消息
            let msg = Message::new("test-id", "test-content")
                .with_delay(initial_delay_seconds)
                .with_retry_config(retry_config.clone());
            
            // 验证首次执行时间 = creation_time + initial_delay
            if let Some(execute_at) = msg.execute_at {
                let expected_execute_at = creation_time + initial_delay_seconds as i64;
                // 允许1秒的时间误差（测试执行时间）
                prop_assert!(
                    (execute_at - expected_execute_at).abs() <= 1,
                    "Initial execute_at should be creation_time + initial_delay, got {} expected around {}",
                    execute_at, expected_execute_at
                );
            } else {
                return Err(TestCaseError::fail("execute_at should be set"));
            }
            
            // 模拟消息处理失败
            let mut failed_msg = msg.clone();
            let failure_time = chrono::Utc::now().timestamp();
            failed_msg.record_retry_failure("simulated failure".to_string());
            
            // 计算重试延迟（独立于初始延迟）
            let retry_delay = retry_config.calculate_delay(0); // 第一次重试
            
            // 验证重试时的执行时间应该是 failure_time + retry_delay
            // 而不是受初始延迟影响
            let expected_retry_execute_at = failure_time + retry_delay as i64;
            
            // 模拟重试调度：设置新的 execute_at
            failed_msg.execute_at = Some(expected_retry_execute_at);
            
            // 验证重试延迟的计算是独立的
            if let Some(next_delay) = failed_msg.next_retry_delay() {
                let expected_next_delay = retry_config.calculate_delay(failed_msg.retry_count);
                prop_assert_eq!(
                    next_delay, expected_next_delay,
                    "Retry delay should be calculated independently of initial delay"
                );
            }
            
            // 验证初始延迟和重试延迟是不同的值（除非巧合相等）
            // 重试延迟应该基于 retry_config，而不是 initial_delay_seconds
            let first_retry_delay = retry_config.calculate_delay(0);
            
            // 验证重试延迟的计算公式：initial_delay * (backoff_multiplier ^ 0)
            let expected_first_retry = retry_config.initial_delay;
            prop_assert_eq!(
                first_retry_delay, expected_first_retry,
                "First retry delay should equal retry_config.initial_delay"
            );
            
            // 验证两者独立性：初始延迟和重试延迟可以是不同的值
            // （这是设计的核心：两个延迟机制互不干扰）
            // 我们不要求它们必须不同，但要验证它们是独立计算的
            
            // 验证第二次重试的延迟应该按指数增长
            if retry_config.max_retries > 1 {
                let second_retry_delay = retry_config.calculate_delay(1);
                let expected_second_retry = (retry_config.initial_delay as f64 
                    * retry_config.backoff_multiplier) as u64;
                prop_assert_eq!(
                    second_retry_delay, expected_second_retry,
                    "Second retry delay should follow exponential backoff"
                );
            }
        }
    }
}
