# 设计文档

## 概述

本设计文档描述了为现有 Redis Stream 消息队列系统添加延迟执行和失败重试机制的技术方案。该功能通过扩展现有的 `Message` 结构体和 `Consumer` 组件，实现消息的延迟调度、自动重试、指数退避和死信队列管理。

核心设计原则：
- 可配置性：所有重试参数都可自定义
- 可观测性：提供完整的重试历史和统计信息
- 容错性：通过死信队列处理最终失败的消息

## 架构

### 整体架构

```
┌─────────────┐
│  Producer   │
│             │
│ - send()    │
│ - delay()   │
└──────┬──────┘
       │
       ▼
┌─────────────────────────────────────┐
│      Redis Stream                   │
│                                     │
│  ┌──────────────┐  ┌─────────────┐ │
│  │ Main Queue   │  │ DLQ Stream  │ │
│  │              │  │             │ │
│  └──────────────┘  └─────────────┘ │
└─────────────────────────────────────┘
       │                    │
       ▼                    ▼
┌──────────────────┐  ┌──────────────┐
│   Consumer       │  │ DLQ Manager  │
│                  │  │              │
│ - read()         │  │ - list()     │
│ - retry()        │  │ - requeue()  │
│ - check_timeout()│  └──────────────┘
└──────────────────┘
```

### 组件交互流程

1. **正常流程**：Producer → Main Queue → Consumer → ACK
2. **延迟流程**：Producer (with delay) → Main Queue → Consumer (skip until ready) → Process
3. **重试流程**：Consumer (fail) → Retry Scheduler → Main Queue (with delay) → Consumer
4. **死信流程**：Consumer (max retries) → DLQ Stream → DLQ Manager
5. **延迟+重试组合流程**：
   - 初始：Producer (delay + retry config) → Main Queue
   - 延迟期间：Consumer 跳过（未到执行时间）
   - 延迟到期：Consumer 处理 → 失败
   - 重试调度：Retry Scheduler 计算新延迟 → Main Queue (新 execute_at)
   - 重试执行：Consumer 再次处理（带递增的重试延迟）
   - 最终：成功 ACK 或达到最大重试次数移至 DLQ

## 延迟和重试的组合语义

### 场景说明

当消息同时设置了延迟（`execute_at`）和重试配置（`retry_config`）时，系统行为如下：

1. **初始延迟**：
   - 消息首次发送时，`execute_at` 设置为 `current_time + delay_seconds`
   - 消费者在 `execute_at` 之前不会处理该消息
   - 这是用户指定的"首次执行时间"

2. **处理失败后的重试延迟**：
   - 如果消息在 `execute_at` 到达后被处理但失败
   - 系统计算重试延迟：`initial_delay * (backoff_multiplier ^ retry_count)`
   - 新的 `execute_at` = `current_time + 重试延迟`
   - 注意：重试延迟是**独立计算**的，不累加初始延迟

3. **时间线示例**：
   ```
   T0: 发送消息，delay=300秒（5分钟），retry_config={max_retries:3, initial_delay:10, backoff:2.0}
   T0+300: 消息到达执行时间，消费者开始处理
   T0+305: 处理失败（耗时5秒）
   T0+305: 计算重试延迟 = 10 * (2.0 ^ 0) = 10秒
   T0+315: 第1次重试开始
   T0+320: 再次失败
   T0+320: 计算重试延迟 = 10 * (2.0 ^ 1) = 20秒
   T0+340: 第2次重试开始
   T0+345: 再次失败
   T0+345: 计算重试延迟 = 10 * (2.0 ^ 2) = 40秒
   T0+385: 第3次重试开始
   T0+390: 再次失败
   T0+390: 达到最大重试次数，移至死信队列
   ```

4. **语义总结**：
   - **初始延迟**：控制"何时首次执行"
   - **重试延迟**：控制"失败后何时重试"
   - 两者独立工作，互不干扰
   - 重试延迟使用指数退避策略，避免频繁重试

### 使用场景

- **定时任务 + 容错**：在特定时间执行任务，失败后自动重试
  ```rust
  Message::new("daily-report", "generate report")
      .with_delay(86400)  // 24小时后执行
      .with_retry_config(RetryConfig::default())
  ```

- **延迟通知 + 可靠性**：延迟发送通知，确保送达
  ```rust
  Message::new("reminder", "meeting in 1 hour")
      .with_delay(3000)  // 50分钟后发送提醒
      .with_retry_config(RetryConfig {
          max_retries: 5,
          initial_delay: 30,
          backoff_multiplier: 1.5,
          timeout: Some(60),
      })
  ```

## 组件和接口

### 1. RetryConfig 结构体

重试策略配置结构：

```rust
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetryConfig {
    /// 最大重试次数（默认 3）
    pub max_retries: u32,
    
    /// 初始重试延迟（秒，默认 1）
    pub initial_delay: u64,
    
    /// 延迟增长因子（默认 2.0，指数退避）
    pub backoff_multiplier: f64,
    
    /// 消息处理超时时间（秒，None 表示无限制）
    pub timeout: Option<u64>,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_retries: 3,
            initial_delay: 1,
            backoff_multiplier: 2.0,
            timeout: None,
        }
    }
}

impl RetryConfig {
    /// 计算第 n 次重试的延迟时间
    /// 公式：initial_delay * (backoff_multiplier ^ retry_count)
    pub fn calculate_delay(&self, retry_count: u32) -> u64;
}
```

### 2. RetryHistory 结构体

重试历史记录：

```rust
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetryAttempt {
    /// 重试时间戳
    pub timestamp: i64,
    
    /// 失败原因
    pub error: String,
    
    /// 重试次数（第几次重试）
    pub attempt: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetryHistory {
    /// 重试记录列表
    pub attempts: Vec<RetryAttempt>,
}
```

### 3. 扩展 Message 结构体

在现有 `Message` 结构体中添加延迟和重试相关字段：

```rust
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Message {
    // ... 现有字段 ...
    pub id: String,
    pub content: String,
    pub timestamp: i64,
    
    // 新增字段
    /// 延迟执行时间（Unix 时间戳，None 表示立即执行）
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execute_at: Option<i64>,
    
    /// 重试配置
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_config: Option<RetryConfig>,
    
    /// 当前重试次数
    #[serde(default)]
    pub retry_count: u32,
    
    /// 重试历史
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_history: Option<RetryHistory>,
    
    /// 处理开始时间（用于超时检测）
    #[serde(skip_serializing_if = "Option::is_none")]
    pub processing_started_at: Option<i64>,
    
    #[serde(flatten)]
    pub extra: HashMap<String, String>,
}
```

新增方法：

```rust
impl Message {
    /// 设置延迟执行时间（秒）
    pub fn with_delay(mut self, delay_seconds: u64) -> Self;
    
    /// 设置重试配置
    pub fn with_retry_config(mut self, config: RetryConfig) -> Self;
    
    /// 检查消息是否已到达执行时间
    pub fn is_ready_to_execute(&self) -> bool;
    
    /// 检查消息是否超时
    pub fn is_timeout(&self) -> bool;
    
    /// 记录重试失败
    pub fn record_retry_failure(&mut self, error: String);
    
    /// 检查是否可以重试
    pub fn can_retry(&self) -> bool;
    
    /// 计算下次重试的延迟时间
    pub fn next_retry_delay(&self) -> Option<u64>;
}
```

### 4. 扩展 Producer

Producer 不需要添加新方法，因为 `Message` 已经包含了延迟和重试配置。使用方式：

```rust
// 示例 1：仅延迟执行
let msg = Message::new("task-1", "process order")
    .with_delay(300);  // 5 分钟后执行
producer.send(&msg)?;

// 示例 2：仅重试配置
let msg = Message::new("task-2", "send email")
    .with_retry_config(RetryConfig {
        max_retries: 5,
        initial_delay: 2,
        backoff_multiplier: 2.0,
        timeout: Some(30),
    });
producer.send(&msg)?;

// 示例 3：既延迟又重试（链式调用）
let msg = Message::new("task-3", "generate report")
    .with_delay(600)  // 10 分钟后执行
    .with_retry_config(RetryConfig::default());  // 使用默认重试策略
producer.send(&msg)?;

// 示例 4：完整配置
let msg = Message::new("task-4", "backup database")
    .with_delay(3600)  // 1 小时后执行
    .with_retry_config(RetryConfig {
        max_retries: 3,
        initial_delay: 5,
        backoff_multiplier: 3.0,
        timeout: Some(300),
    });
producer.send(&msg)?;
```

**设计说明**：
- `Message` 的 `with_delay()` 和 `with_retry_config()` 方法返回 `Self`，支持链式调用
- 两个方法可以任意组合使用，互不影响
- 如果只需要延迟，不调用 `with_retry_config()`
- 如果只需要重试，不调用 `with_delay()`
- 如果两者都需要，按任意顺序链式调用即可

### 5. 扩展 Consumer

在现有 `Consumer` 中添加重试处理逻辑：

```rust
impl Consumer {
    /// 读取消息（过滤未到达执行时间的消息）
    pub fn read_messages_with_delay(&self, options: &ConsumerOptions) -> Result<Vec<ReceivedMessage>>;
    
    /// 处理消息失败，调度重试
    pub fn handle_failure(&self, message: &ReceivedMessage, error: String) -> Result<()>;
    
    /// 检查并处理超时消息
    pub fn check_timeout(&self, message: &ReceivedMessage) -> Result<bool>;
    
    /// 将消息移至死信队列
    pub fn move_to_dlq(&self, message: &ReceivedMessage) -> Result<()>;
    
    /// 持续监听消息（带重试支持）
    pub fn consume_with_retry<F>(&self, options: ConsumerOptions, handler: F) -> Result<()>
    where
        F: FnMut(ReceivedMessage) -> Result<()>;
}
```

### 6. DeadLetterQueue 管理器

新增死信队列管理组件：

```rust
pub struct DeadLetterQueue {
    client: Client,
    dlq_stream_name: String,
}

impl DeadLetterQueue {
    /// 创建死信队列管理器
    pub fn new(client: Client, dlq_stream_name: String) -> Self;
    
    /// 添加消息到死信队列
    pub fn add(&self, message: &Message) -> Result<String>;
    
    /// 列出死信队列中的所有消息
    pub fn list(&self, count: usize) -> Result<Vec<ReceivedMessage>>;
    
    /// 从死信队列重新处理消息
    pub fn requeue(&self, message_id: &str, reset_retry: bool) -> Result<()>;
    
    /// 删除死信队列中的消息
    pub fn delete(&self, message_id: &str) -> Result<()>;
}
```

### 7. RetryScheduler

重试调度器（内部组件）：

```rust
struct RetryScheduler {
    client: Client,
    stream_name: String,
}

impl RetryScheduler {
    /// 调度消息重试
    pub fn schedule_retry(&self, message: &mut Message) -> Result<String>;
}
```

## 数据模型

### Redis Stream 数据结构

#### 主队列消息格式

```
Stream: "task_queue"
Message ID: "1234567890-0"
Fields:
  - id: "msg-001"
  - content: "process order"
  - timestamp: "1234567890"
  - execute_at: "1234567900"  (可选)
  - retry_config: "{...}"      (JSON 序列化)
  - retry_count: "0"
  - retry_history: "[...]"     (JSON 序列化，可选)
  - processing_started_at: "1234567895" (可选)
```

#### 死信队列消息格式

```
Stream: "task_queue:dlq"
Message ID: "1234567890-0"
Fields:
  - (所有原始消息字段)
  - dlq_timestamp: "1234567900"
  - final_error: "max retries exceeded"
```

### 时间戳计算

- **execute_at**：`current_timestamp + delay_seconds`
- **下次重试时间**：`current_timestamp + initial_delay * (backoff_multiplier ^ retry_count)`
- **超时检测**：`current_timestamp - processing_started_at > timeout`

## 正确性属性

*属性是一个特征或行为，应该在系统的所有有效执行中保持为真——本质上是关于系统应该做什么的形式化陈述。属性作为人类可读规范和机器可验证正确性保证之间的桥梁。*

### 属性反思

在编写正确性属性之前，让我们识别并消除冗余：

1. **合并的属性**：
   - 1.3 和 1.4 都测试消息过滤逻辑，可以合并为一个属性
   - 3.5 和 5.1 都测试达到最大重试次数后移至死信队列，应该合并

2. **边界情况**：
   - 1.5（延迟时间为 0）、2.5（默认重试配置）、6.5（未设置超时）是边界情况，将由生成器处理

3. **日志相关**：
   - 7.1-7.4 是日志输出，不是核心业务逻辑，不需要属性测试

经过反思，我们将专注于以下核心属性：

### 属性 1：延迟时间计算正确性
*对于任意*消息和延迟时间，设置延迟后，消息的 `execute_at` 应该等于当前时间戳加上延迟秒数
**验证需求：1.2**

### 属性 2：消息过滤正确性
*对于任意*消息集合，消费者读取时应该只返回 `execute_at` 为 None 或小于等于当前时间戳的消息
**验证需求：1.3, 1.4**

### 属性 3：重试配置往返一致性
*对于任意*重试配置，将其序列化到消息中再反序列化，应该得到相同的配置
**验证需求：2.4**

### 属性 4：重试延迟计算正确性
*对于任意*初始延迟、增长因子和重试次数，计算的延迟时间应该等于 `initial_delay * (backoff_multiplier ^ retry_count)`
**验证需求：3.3**

### 属性 5：重试计数器递增
*对于任意*消息，每次记录重试失败后，`retry_count` 应该递增 1
**验证需求：3.1, 4.2**

### 属性 6：重试历史完整性
*对于任意*消息和失败原因列表，每次记录失败后，重试历史的长度应该等于重试次数
**验证需求：4.3, 4.4, 4.5**

### 属性 7：最大重试次数限制
*对于任意*消息，当 `retry_count` 达到 `max_retries` 时，`can_retry()` 应该返回 false
**验证需求：3.5, 5.1**

### 属性 8：死信队列数据完整性
*对于任意*消息，移至死信队列后，所有原始字段（id、content、timestamp、extra）应该保持不变
**验证需求：5.2**

### 属性 9：超时检测正确性
*对于任意*消息和超时配置，如果 `current_time - processing_started_at > timeout`，则 `is_timeout()` 应该返回 true
**验证需求：6.3**

### 属性 10：统计信息准确性
*对于任意*消息处理历史，系统统计的总重试次数应该等于所有消息的 `retry_count` 之和
**验证需求：7.5**

### 属性 11：初始状态正确性
*对于任意*新创建的消息，`retry_count` 应该初始化为 0，`retry_history` 应该为空或 None
**验证需求：4.1**

### 属性 12：重试调度正确性
*对于任意*可重试的消息（`can_retry()` 返回 true），调度重试后，消息应该被重新放入队列，且 `execute_at` 应该设置为未来时间
**验证需求：3.4**

### 属性 13：延迟和重试组合独立性
*对于任意*同时设置了初始延迟和重试配置的消息，首次执行时间应该等于 `creation_time + initial_delay`，重试时的执行时间应该等于 `failure_time + retry_delay`，两者互不影响
**验证需求：1.6**

## 错误处理

### 错误类型

```rust
#[derive(Debug, thiserror::Error)]
pub enum RetryError {
    #[error("消息已达到最大重试次数")]
    MaxRetriesExceeded,
    
    #[error("消息处理超时")]
    ProcessingTimeout,
    
    #[error("无效的重试配置: {0}")]
    InvalidRetryConfig(String),
    
    #[error("死信队列操作失败: {0}")]
    DLQError(String),
    
    #[error("Redis 错误: {0}")]
    RedisError(#[from] redis::RedisError),
}
```

### 错误处理策略

1. **消息处理失败**：
   - 记录失败原因到重试历史
   - 检查是否可以重试
   - 可重试：调度重试
   - 不可重试：移至死信队列

2. **超时处理**：
   - 将超时视为处理失败
   - 按照重试策略处理

3. **Redis 连接失败**：
   - 向上传播错误
   - 由调用方决定重试策略

4. **死信队列操作失败**：
   - 记录错误日志
   - 保留原始消息在主队列中（避免消息丢失）

## 测试策略

### 单元测试

使用 Rust 的标准测试框架进行单元测试：

1. **RetryConfig 测试**：
   - 测试默认配置值
   - 测试延迟计算公式
   - 测试边界情况（0 次重试、极大延迟等）

2. **Message 扩展方法测试**：
   - 测试 `with_delay()` 设置正确的 `execute_at`
   - 测试 `is_ready_to_execute()` 的时间判断
   - 测试 `record_retry_failure()` 更新历史
   - 测试 `can_retry()` 的边界条件

3. **序列化测试**：
   - 测试带重试配置的消息序列化/反序列化
   - 测试向后兼容性（旧消息格式）

### 属性测试

使用 `proptest` 库进行属性测试：

1. **测试库**：proptest 0.10+
2. **测试配置**：每个属性测试运行 100 次迭代
3. **生成器策略**：
   - 时间戳：1000000000..2000000000
   - 延迟时间：0..86400（0-24小时）
   - 重试次数：0..10
   - 增长因子：1.0..5.0
   - 超时时间：Option<1..3600>

4. **属性测试列表**：
   - **Feature: delayed-retry-mechanism, Property 1**: 延迟时间计算正确性
   - **Feature: delayed-retry-mechanism, Property 2**: 消息过滤正确性
   - **Feature: delayed-retry-mechanism, Property 3**: 重试配置往返一致性
   - **Feature: delayed-retry-mechanism, Property 4**: 重试延迟计算正确性
   - **Feature: delayed-retry-mechanism, Property 5**: 重试计数器递增
   - **Feature: delayed-retry-mechanism, Property 6**: 重试历史完整性
   - **Feature: delayed-retry-mechanism, Property 7**: 最大重试次数限制
   - **Feature: delayed-retry-mechanism, Property 8**: 死信队列数据完整性
   - **Feature: delayed-retry-mechanism, Property 9**: 超时检测正确性
   - **Feature: delayed-retry-mechanism, Property 10**: 统计信息准确性
   - **Feature: delayed-retry-mechanism, Property 11**: 初始状态正确性
   - **Feature: delayed-retry-mechanism, Property 12**: 重试调度正确性

### 集成测试

1. **端到端重试流程**：
   - 发送消息 → 处理失败 → 自动重试 → 最终成功
   - 发送消息 → 多次失败 → 移至死信队列

2. **延迟执行测试**：
   - 发送延迟消息 → 验证在延迟时间前不被消费 → 延迟后被消费

3. **超时测试**：
   - 发送带超时配置的消息 → 模拟长时间处理 → 验证超时检测

4. **死信队列测试**：
   - 消息达到最大重试次数 → 验证出现在死信队列 → 重新处理

### 测试数据生成

使用 proptest 的策略生成器：

```rust
use proptest::prelude::*;

// 生成 RetryConfig
prop_compose! {
    fn retry_config_strategy()(
        max_retries in 0u32..10,
        initial_delay in 1u64..60,
        backoff_multiplier in 1.0f64..5.0,
        timeout in prop::option::of(1u64..3600)
    ) -> RetryConfig {
        RetryConfig {
            max_retries,
            initial_delay,
            backoff_multiplier,
            timeout,
        }
    }
}

// 生成 Message
prop_compose! {
    fn message_strategy()(
        id in "[a-z]{5,10}",
        content in ".*",
        delay in prop::option::of(0u64..86400),
        retry_config in prop::option::of(retry_config_strategy())
    ) -> Message {
        let mut msg = Message::new(id, content);
        if let Some(d) = delay {
            msg = msg.with_delay(d);
        }
        if let Some(rc) = retry_config {
            msg = msg.with_retry_config(rc);
        }
        msg
    }
}
```

## 实现注意事项

1. **向后兼容性**：
   - 所有新字段使用 `Option` 类型
   - 使用 `#[serde(skip_serializing_if = "Option::is_none")]` 避免序列化 None 值
   - 使用 `#[serde(default)]` 为旧消息提供默认值

2. **时间处理**：
   - 统一使用 UTC 时间戳
   - 使用 `chrono::Utc::now().timestamp()` 获取当前时间

3. **并发安全**：
   - Redis Stream 的消费者组机制保证消息不会被重复消费
   - 重试调度使用新的消息 ID，避免冲突

4. **性能优化**：
   - 批量读取消息时过滤未到达执行时间的消息
   - 使用 Redis Pipeline 批量操作

5. **监控和日志**：
   - 每次重试输出日志
   - 移至死信队列时输出警告日志
   - 提供统计信息查询接口
