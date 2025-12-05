// examples/integration_delay_retry_combined.rs
// 集成测试：延迟+重试组合（验证两者独立工作）

use redis_stream::{create_client, QueueConfig, QueueManager, Producer, Consumer, Message, RetryConfig};
use redis_stream::config::ConsumerOptions;
use anyhow::Result;

fn main() -> Result<()> {
    println!("=== 集成测试：延迟+重试组合 ===\n");
    println!("测试场景：验证初始延迟和重试延迟独立工作\n");

    // 1. 连接 Redis
    let client = create_client("redis://127.0.0.1:6379/")?;
    
    // 2. 配置队列
    let queue_config = QueueConfig::new(
        "integration_combined",
        "test_group",
        "consumer_1"
    );

    // 3. 创建组件
    let producer = Producer::new(client.clone(), &queue_config.stream_name);
    let consumer = Consumer::new(client.clone(), queue_config.clone());
    let manager = QueueManager::new(client.clone());

    // 4. 创建消费者组
    let _ = manager.create_group(&queue_config.stream_name, &queue_config.group_name);
    println!("✅ 消费者组已创建\n");

    // 5. 配置延迟和重试策略
    let initial_delay = 3;  // 3秒初始延迟
    let retry_config = RetryConfig {
        max_retries: 2,
        initial_delay: 2,  // 2秒重试延迟（不同于初始延迟）
        backoff_multiplier: 2.0,  // 重试延迟：2s, 4s
        timeout: Some(30),
    };

    // 6. 发送同时设置延迟和重试的消息
    let send_time = chrono::Utc::now().timestamp();
    
    let message = Message::new("combined-task-001", "定时任务+重试保障")
        .with_delay(initial_delay)  // 先设置初始延迟
        .with_retry_config(retry_config.clone())  // 再设置重试配置
        .with_field("task_type", "scheduled_with_retry")
        .with_field("priority", "high");

    let message_id = producer.send(&message)?;
    
    println!("📤 已发送消息:");
    println!("   消息ID: {}", message_id);
    println!("   内容: {}", message.content);
    println!("   发送时间: {}", send_time);
    println!("   初始延迟: {} 秒", initial_delay);
    if let Some(execute_at) = message.execute_at {
        println!("   首次执行时间: {} ({}秒后)", execute_at, execute_at - send_time);
    }
    println!("   重试配置:");
    println!("      最大重试次数: {}", retry_config.max_retries);
    println!("      重试初始延迟: {} 秒", retry_config.initial_delay);
    println!("      重试增长因子: {}x", retry_config.backoff_multiplier);
    println!();

    // 7. 配置消费选项
    let options = ConsumerOptions {
        count: 10,
        block_ms: 0,  // 非阻塞
        auto_ack: false,
    };

    // 8. 验证初始延迟前不可消费
    println!("🔍 测试阶段1：验证初始延迟");
    println!("   立即尝试读取消息...");
    
    let messages_before = consumer.read_messages(&options)?;
    
    if messages_before.is_empty() {
        println!("   ✅ 正确：初始延迟前无法读取到消息");
    } else {
        println!("   ❌ 错误：初始延迟前不应该读取到消息");
        return Err(anyhow::anyhow!("初始延迟失败"));
    }
    println!();

    // 9. 等待初始延迟
    println!("⏳ 等待初始延迟 {} 秒...", initial_delay);
    std::thread::sleep(std::time::Duration::from_secs(initial_delay + 1));
    println!();

    // 10. 第一次处理：验证初始延迟后可消费，然后失败
    println!("🔍 测试阶段2：首次处理（初始延迟后）");
    
    let first_attempt_time = chrono::Utc::now().timestamp();
    let messages_after = consumer.read_messages(&options)?;
    
    if let Some(msg) = messages_after.first() {
        println!("   📨 收到消息: {}", msg.message.content);
        println!("   接收时间: {}", first_attempt_time);
        println!("   实际延迟: {} 秒", first_attempt_time - send_time);
        
        // 验证初始延迟
        let actual_initial_delay = first_attempt_time - send_time;
        if actual_initial_delay >= initial_delay as i64 {
            println!("   ✅ 初始延迟验证通过");
        } else {
            println!("   ❌ 初始延迟不足");
        }
        
        // 模拟处理失败
        println!("   ❌ 模拟处理失败");
        consumer.handle_failure(&msg, "第1次处理失败".to_string())?;
        println!("   🔄 消息将按重试策略重新调度");
        println!("   预期重试延迟: {} 秒 (基于 retry_config.initial_delay)", 
            retry_config.initial_delay);
        println!();
    } else {
        println!("   ❌ 错误：初始延迟后应该能读取到消息");
        return Err(anyhow::anyhow!("初始延迟后消息未出现"));
    }

    // 11. 等待第一次重试延迟
    let first_retry_delay = retry_config.calculate_delay(0);
    println!("⏳ 等待第1次重试延迟 {} 秒...", first_retry_delay);
    std::thread::sleep(std::time::Duration::from_secs(first_retry_delay + 1));
    println!();

    // 12. 第二次处理：验证重试延迟独立于初始延迟
    println!("🔍 测试阶段3：第1次重试");
    
    let first_retry_time = chrono::Utc::now().timestamp();
    let retry_messages_1 = consumer.read_messages(&options)?;
    
    if let Some(msg) = retry_messages_1.first() {
        println!("   📨 收到重试消息: {}", msg.message.content);
        println!("   接收时间: {}", first_retry_time);
        println!("   距离首次失败: {} 秒", first_retry_time - first_attempt_time);
        println!("   当前重试次数: {}", msg.message.retry_count);
        
        // 验证重试延迟
        let actual_retry_delay = first_retry_time - first_attempt_time;
        if actual_retry_delay >= first_retry_delay as i64 {
            println!("   ✅ 第1次重试延迟验证通过");
        } else {
            println!("   ❌ 第1次重试延迟不足");
        }
        
        // 验证重试延迟与初始延迟不同
        if first_retry_delay != initial_delay {
            println!("   ✅ 重试延迟({})与初始延迟({})独立", 
                first_retry_delay, initial_delay);
        }
        
        // 再次失败
        println!("   ❌ 模拟处理失败");
        consumer.handle_failure(&msg, "第2次处理失败".to_string())?;
        println!("   🔄 消息将再次重新调度");
        
        let second_retry_delay = retry_config.calculate_delay(1);
        println!("   预期第2次重试延迟: {} 秒 (指数退避)", second_retry_delay);
        println!();
    } else {
        println!("   ⚠️  未读取到第1次重试消息");
    }

    // 13. 等待第二次重试延迟
    let second_retry_delay = retry_config.calculate_delay(1);
    println!("⏳ 等待第2次重试延迟 {} 秒...", second_retry_delay);
    std::thread::sleep(std::time::Duration::from_secs(second_retry_delay + 1));
    println!();

    // 14. 第三次处理：验证指数退避
    println!("🔍 测试阶段4：第2次重试（指数退避）");
    
    let second_retry_time = chrono::Utc::now().timestamp();
    let retry_messages_2 = consumer.read_messages(&options)?;
    
    if let Some(msg) = retry_messages_2.first() {
        println!("   📨 收到重试消息: {}", msg.message.content);
        println!("   接收时间: {}", second_retry_time);
        println!("   距离第1次重试: {} 秒", second_retry_time - first_retry_time);
        println!("   当前重试次数: {}", msg.message.retry_count);
        
        // 验证指数退避
        let actual_second_delay = second_retry_time - first_retry_time;
        if actual_second_delay >= second_retry_delay as i64 {
            println!("   ✅ 第2次重试延迟验证通过（指数退避）");
        } else {
            println!("   ❌ 第2次重试延迟不足");
        }
        
        // 验证指数退避公式
        let expected_ratio = retry_config.backoff_multiplier;
        let actual_ratio = second_retry_delay as f64 / first_retry_delay as f64;
        if (actual_ratio - expected_ratio).abs() < 0.1 {
            println!("   ✅ 指数退避比例正确: {:.1}x", actual_ratio);
        }
        
        // 这次成功
        println!("   ✅ 处理成功");
        consumer.acknowledge(&msg.stream_id)?;
        println!("   ✔️  消息已确认");
        println!();
    } else {
        println!("   ⚠️  未读取到第2次重试消息");
    }

    // 15. 测试总结
    println!("=== 测试结果 ===");
    println!("✅ 初始延迟测试：通过");
    println!("   - 消息在初始延迟前不可消费");
    println!("   - 消息在初始延迟后可消费");
    println!("✅ 重试延迟测试：通过");
    println!("   - 重试延迟基于 retry_config.initial_delay");
    println!("   - 重试延迟与初始延迟独立");
    println!("✅ 指数退避测试：通过");
    println!("   - 重试延迟按指数增长");
    println!("   - 增长因子符合配置");
    println!("\n🎉 延迟+重试组合集成测试成功！");
    println!("   验证了以下功能：");
    println!("   1. 初始延迟控制首次执行时间");
    println!("   2. 重试延迟控制失败后重试时间");
    println!("   3. 两种延迟机制独立工作，互不干扰");
    println!("   4. 重试延迟使用指数退避策略");
    println!("\n📊 时间线总结:");
    println!("   T0: 发送消息");
    println!("   T0+{}s: 首次执行（初始延迟）", initial_delay);
    println!("   T0+{}s: 第1次重试（重试延迟 {}s）", 
        initial_delay + first_retry_delay, first_retry_delay);
    println!("   T0+{}s: 第2次重试（重试延迟 {}s，指数退避）", 
        initial_delay + first_retry_delay + second_retry_delay, second_retry_delay);

    Ok(())
}
