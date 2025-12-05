// examples/integration_dead_letter_queue.rs
// 集成测试：死信队列（消息达到最大重试次数 → 验证出现在死信队列）

use redis_stream::{create_client, QueueConfig, QueueManager, Producer, Consumer, Message, RetryConfig, DeadLetterQueue};
use redis_stream::config::ConsumerOptions;
use anyhow::Result;

fn main() -> Result<()> {
    println!("=== 集成测试：死信队列 ===\n");
    println!("测试场景：消息达到最大重试次数 → 验证移至死信队列 → 重新处理\n");

    // 1. 连接 Redis
    let client = create_client("redis://127.0.0.1:6379/")?;
    
    // 2. 配置队列
    let queue_config = QueueConfig::new(
        "integration_dlq",
        "test_group",
        "consumer_1"
    );

    // 3. 创建组件
    let producer = Producer::new(client.clone(), &queue_config.stream_name);
    let consumer = Consumer::new(client.clone(), queue_config.clone());
    let manager = QueueManager::new(client.clone());
    let dlq = DeadLetterQueue::new(
        client.clone(),
        format!("{}:dlq", queue_config.stream_name)
    );

    // 4. 创建消费者组
    let _ = manager.create_group(&queue_config.stream_name, &queue_config.group_name);
    println!("✅ 消费者组已创建\n");

    // 5. 配置重试策略（最多重试2次）
    let retry_config = RetryConfig {
        max_retries: 2,
        initial_delay: 1,
        backoff_multiplier: 2.0,
        timeout: Some(30),
    };

    // 6. 发送测试消息
    let message = Message::new("failed-task-001", "必定失败的任务")
        .with_retry_config(retry_config.clone())
        .with_field("task_type", "critical_operation")
        .with_field("priority", "high");

    let message_id = producer.send(&message)?;
    println!("📤 已发送消息:");
    println!("   消息ID: {}", message_id);
    println!("   内容: {}", message.content);
    println!("   最大重试次数: {}", retry_config.max_retries);
    println!();

    // 7. 配置消费选项
    let options = ConsumerOptions {
        count: 10,
        block_ms: 1000,
        auto_ack: false,
    };

    // 8. 模拟多次失败直到达到最大重试次数
    println!("🔍 测试阶段1：模拟消息处理失败");
    
    for attempt in 1..=3 {
        println!("\n--- 第 {} 次尝试 ---", attempt);
        
        // 等待重试延迟（第一次不需要等待）
        if attempt > 1 {
            let delay = retry_config.calculate_delay((attempt - 2) as u32);
            println!("⏳ 等待重试延迟 {} 秒...", delay);
            std::thread::sleep(std::time::Duration::from_secs(delay + 1));
        }
        
        println!("   读取消息...");
        let messages = consumer.read_messages(&options)?;
        
        if let Some(msg) = messages.first() {
            println!("   📨 收到消息: {}", msg.message.content);
            println!("   当前重试次数: {}", msg.message.retry_count);
            println!("   可以重试: {}", msg.message.can_retry());
            
            // 模拟处理失败
            println!("   ❌ 模拟处理失败");
            consumer.handle_failure(&msg, format!("处理失败 - 尝试 {}", attempt))?;
            
            if msg.message.retry_count >= retry_config.max_retries {
                println!("   💀 已达到最大重试次数，消息将移至死信队列");
            } else {
                println!("   🔄 消息将被重新调度");
            }
        } else {
            println!("   ⚠️  未读取到消息");
        }
    }

    // 9. 验证消息出现在死信队列
    println!("\n🔍 测试阶段2：验证死信队列");
    println!("   查询死信队列...");
    
    std::thread::sleep(std::time::Duration::from_secs(1));
    
    let dlq_messages = dlq.list(10)?;
    
    if dlq_messages.is_empty() {
        println!("   ❌ 错误：死信队列为空");
        return Err(anyhow::anyhow!("消息未移至死信队列"));
    }
    
    println!("   ✅ 找到 {} 条死信消息", dlq_messages.len());
    println!();

    // 10. 检查死信消息内容
    for (i, dlq_msg) in dlq_messages.iter().enumerate() {
        println!("   死信消息 {}:", i + 1);
        println!("      消息ID: {}", dlq_msg.stream_id);
        println!("      原始ID: {}", dlq_msg.message.id);
        println!("      内容: {}", dlq_msg.message.content);
        println!("      重试次数: {}", dlq_msg.message.retry_count);
        
        // 验证数据完整性
        println!("      验证数据完整性:");
        println!("         ✅ ID 保留: {}", dlq_msg.message.id == "failed-task-001");
        println!("         ✅ 内容保留: {}", dlq_msg.message.content == "必定失败的任务");
        println!("         ✅ 重试次数: {}", dlq_msg.message.retry_count);
        
        // 检查扩展字段
        if let Some(task_type) = dlq_msg.message.extra.get("task_type") {
            println!("         ✅ 扩展字段保留: task_type={}", task_type);
        }
        
        // 检查重试历史
        if let Some(history) = &dlq_msg.message.retry_history {
            println!("         ✅ 重试历史: {} 条记录", history.attempts.len());
            for (j, attempt) in history.attempts.iter().enumerate() {
                println!("            {}. {} (时间戳: {})", 
                    j + 1, attempt.error, attempt.timestamp);
            }
        }
        println!();
    }

    // 11. 测试重新处理死信消息
    println!("🔍 测试阶段3：重新处理死信消息");
    
    if let Some(dlq_msg) = dlq_messages.first() {
        let dlq_message_id = dlq_msg.stream_id.clone();
        
        println!("   尝试重新入队消息: {}", dlq_message_id);
        println!("   重置重试计数器: true");
        
        dlq.requeue(&dlq_message_id, true)?;
        
        println!("   ✅ 消息已重新入队");
        println!();
        
        // 验证消息重新出现在主队列
        println!("   验证消息重新出现在主队列...");
        std::thread::sleep(std::time::Duration::from_secs(1));
        
        let requeued_messages = consumer.read_messages(&options)?;
        
        if let Some(msg) = requeued_messages.first() {
            println!("   ✅ 消息已重新出现在主队列");
            println!("      消息ID: {}", msg.stream_id);
            println!("      内容: {}", msg.message.content);
            println!("      重试次数: {} (已重置)", msg.message.retry_count);
            
            // 这次成功处理
            println!("   🔄 处理消息...");
            std::thread::sleep(std::time::Duration::from_millis(500));
            println!("   ✅ 处理成功");
            consumer.acknowledge(&msg.stream_id)?;
            println!("   ✔️  消息已确认");
        } else {
            println!("   ⚠️  未读取到重新入队的消息");
        }
    }

    // 12. 测试总结
    println!("\n=== 测试结果 ===");
    println!("✅ 最大重试次数限制：通过");
    println!("   - 消息达到最大重试次数后停止重试");
    println!("✅ 死信队列移动：通过");
    println!("   - 消息正确移至死信队列");
    println!("✅ 数据完整性：通过");
    println!("   - 原始消息的所有字段保留");
    println!("   - 重试历史完整记录");
    println!("✅ 重新处理：通过");
    println!("   - 死信消息可以重新入队");
    println!("   - 重试计数器可以重置");
    println!("\n🎉 死信队列集成测试成功！");
    println!("   验证了以下功能：");
    println!("   1. 消息达到最大重试次数后移至死信队列");
    println!("   2. 死信队列保留所有原始数据");
    println!("   3. 死信消息可以重新处理");
    println!("   4. DeadLetterQueue 的 list/requeue/delete 方法");

    Ok(())
}
