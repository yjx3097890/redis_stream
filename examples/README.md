# Redis Stream 示例

本目录包含多个示例，演示 Redis Stream 消息队列的不同使用场景。

## 前置条件

确保 Redis 服务正在运行：
```bash
redis-server
```

## 示例列表

### 1. 阻塞消费者 (blocking_consumer.rs)

演示持续监听消息的阻塞模式，包括：
- 生产者线程持续发送消息
- 消费者阻塞等待新消息
- 错误处理和重试机制

**运行：**
```bash
cargo run --example blocking_consumer
```

**特点：**
- 阻塞等待 5 秒
- 手动确认模式
- 模拟处理失败场景

---

### 2. 多消费者 (multi_consumer.rs)

演示多个消费者并发处理消息，包括：
- 3 个消费者并发工作
- 消息自动分配到不同消费者
- 负载均衡效果

**运行：**
```bash
cargo run --example multi_consumer
```

**特点：**
- 多线程并发消费
- 不同类型任务处理时间不同
- 最终统计信息

---

### 3. 简单生产者 (simple_producer.rs)

交互式消息生产者，可以手动输入消息内容。

**运行：**
```bash
cargo run --example simple_producer
```

**使用：**
```
消息 > Hello World
✅ 已发送 [1234567890-0]

消息 > 测试消息
✅ 已发送 [1234567891-0]

消息 > quit
```

---

### 4. 简单消费者 (simple_consumer.rs)

配合 simple_producer 使用的消费者，实时显示接收到的消息。

**运行：**
```bash
# 终端 1：启动消费者
cargo run --example simple_consumer

# 终端 2：启动生产者并发送消息
cargo run --example simple_producer
```

**特点：**
- 阻塞等待 10 秒
- 自动确认模式
- 实时显示消息详情

---

### 5. 延迟消息 (delayed_message.rs)

演示延迟执行功能，消息在指定时间后才会被消费。

**运行：**
```bash
cargo run --example delayed_message
```

**特点：**
- 设置延迟执行时间
- 消费者自动过滤未到达执行时间的消息
- 演示延迟和立即执行的对比

---

### 6. 失败处理 (failure_handling.rs)

演示消息处理失败时的重试机制和死信队列。

**运行：**
```bash
cargo run --example failure_handling
```

**特点：**
- 自动重试失败的消息
- 指数退避策略
- 达到最大重试次数后移至死信队列
- 重试历史记录

---

### 7. 死信队列 (dead_letter_queue.rs)

演示死信队列的管理功能。

**运行：**
```bash
cargo run --example dead_letter_queue
```

**特点：**
- 添加消息到死信队列
- 列出死信队列中的消息
- 重新处理死信消息
- 删除死信消息

---

### 8. 带重试的消费 (consume_with_retry.rs)

演示使用 `consume_with_retry()` 方法进行自动重试处理。

**运行：**
```bash
cargo run --example consume_with_retry
```

**特点：**
- 自动处理延迟消息
- 自动检测超时
- 自动重试失败的消息
- 达到最大重试次数后移至死信队列

---

### 9. 统计信息 (statistics_example.rs)

演示系统统计信息的查询和监控。

**运行：**
```bash
cargo run --example statistics_example
```

**特点：**
- 查询总重试次数
- 查询死信队列消息数量
- 实时监控系统状态

---

## 集成测试示例

本目录还包含完整的集成测试示例，用于验证延迟执行和重试机制的端到端功能。

详细文档请参考：[集成测试文档](INTEGRATION_TESTS.md)

### 集成测试列表

1. **端到端重试流程** (`integration_retry_flow.rs`)
   - 测试：发送 → 失败 → 重试 → 成功
   - 验证：重试次数、延迟计算、重试历史

2. **延迟执行** (`integration_delayed_execution.rs`)
   - 测试：延迟前不消费 → 延迟后消费
   - 验证：时间过滤、执行时间判断

3. **超时处理** (`integration_timeout_handling.rs`)
   - 测试：长时间处理 → 超时检测 → 重试
   - 验证：超时检测、处理时间记录

4. **死信队列** (`integration_dead_letter_queue.rs`)
   - 测试：达到最大重试 → 移至死信队列 → 重新处理
   - 验证：数据完整性、重新入队

5. **延迟+重试组合** (`integration_delay_retry_combined.rs`)
   - 测试：初始延迟 + 重试延迟独立性
   - 验证：两种延迟机制互不干扰、指数退避

**运行所有集成测试：**
```bash
# 运行单个集成测试
cargo run --example integration_retry_flow

# 或查看集成测试文档了解如何运行所有测试
cat examples/INTEGRATION_TESTS.md
```

---

## 使用场景

### 场景 1：实时消息处理
```bash
# 适合：实时通知、日志处理
cargo run --example blocking_consumer
```

### 场景 2：高并发任务处理
```bash
# 适合：任务队列、批量处理
cargo run --example multi_consumer
```

### 场景 3：交互式测试
```bash
# 终端 1
cargo run --example simple_consumer

# 终端 2
cargo run --example simple_producer
```

## 清理测试数据

连接到 Redis 并删除测试 Stream：
```bash
redis-cli
> DEL blocking_demo_stream
> DEL multi_consumer_stream
> DEL interactive_stream
```

## 注意事项

1. **Redis 连接**：所有示例默认连接 `redis://127.0.0.1:6379`
2. **数据库**：使用数据库 0
3. **退出方式**：大多数示例使用 `Ctrl+C` 退出
4. **错误处理**：示例包含基本的错误处理逻辑

## 扩展阅读

- [Redis Stream 官方文档](https://redis.io/docs/data-types/streams/)
- [XREADGROUP 命令](https://redis.io/commands/xreadgroup/)
- [消费者组概念](https://redis.io/docs/data-types/streams-tutorial/)
