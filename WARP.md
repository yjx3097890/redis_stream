# WARP.md

This file provides guidance to WARP (warp.dev) when working with code in this repository.

## Commands

### Build and Development
```powershell
# Build the project
cargo build

# Run the main demo
cargo run

# Run examples
cargo run --example blocking_consumer    # Blocking consumer demo
cargo run --example multi_consumer       # Multi-consumer demo
cargo run --example simple_producer      # Interactive producer
cargo run --example simple_consumer      # Interactive consumer

# Check for compilation errors
cargo check

# Run tests
cargo test

# Format code
cargo fmt

# Run linter
cargo clippy
```

### Redis Setup (Required)
```powershell
# Ensure Redis is running on localhost:6379
# Default connection: redis://127.0.0.1:6379/
```

## Architecture

This is a Rust-based Redis Stream message queue implementation with producer-consumer pattern.

### Core Components

**Producer (`producer.rs`)**: Publishes messages to Redis Streams
- `send()` - Send single message with auto-generated ID (XADD)
- `send_batch()` - Send multiple messages
- `send_with_confirmation()` - Send with verification
- `get_stream_info()` / `get_stream_length()` - Stream inspection

**Consumer (`consumer.rs`)**: Reads messages from consumer groups
- `read_messages()` - Read messages using XREADGROUP (blocking or non-blocking)
- `acknowledge()` - Confirm message processing (XACK)
- `consume_blocking()` - Continuous listening with callback handler

**QueueManager (`manager.rs`)**: Lifecycle management for streams and consumer groups
- Consumer group operations: `create_group()`, `delete_group()`, `delete_consumer()`
- Inspection: `get_group_info()`, `get_consumer_info()`
- Maintenance: `trim_stream()`, `delete_stream()`

**Message (`message.rs`)**: Message data structure
- Core fields: `id`, `content`, `timestamp`
- Extensible `extra` HashMap for custom fields
- `with_field()` - Fluent API for adding metadata
- Bidirectional conversion with Redis format

**Config (`config.rs`)**: Configuration structures
- `QueueConfig` - Defines stream name, group name, consumer name, Redis URL
- `ConsumerOptions` - Controls read behavior (blocking time, count, auto-ACK)

### Key Patterns

**Message Flow**:
1. Producer sends message → Redis Stream (XADD command)
2. Consumer group reads new messages (XREADGROUP with ">")
3. Consumer processes and acknowledges (XACK)
4. Messages track pending state until acknowledged

**Consumer Groups**: Multiple consumers in a group automatically split message distribution (each message delivered to one consumer). Multiple groups can independently consume the same stream.

**Message ID Format**: Redis generates IDs as `<millisecond-timestamp>-<sequence>` (e.g., "1699012345678-0")

**Extension Fields**: Messages support arbitrary metadata via `extra` HashMap, serialized alongside core fields in Redis.

## Project Structure

```
src/
├── main.rs          # Demo application showing complete flow
├── lib.rs           # Library entry point and re-exports
├── producer.rs      # Message publishing logic
├── consumer.rs      # Message consumption logic
├── manager.rs       # Stream/group lifecycle management
├── message.rs       # Message data structures
└── config.rs        # Configuration structs

examples/
├── README.md                # Examples documentation
├── blocking_consumer.rs     # Blocking mode consumer demo
├── multi_consumer.rs        # Multiple concurrent consumers
├── simple_producer.rs       # Interactive message producer
└── simple_consumer.rs       # Interactive message consumer
```

## Dependencies

- `redis` (v0.32.7) - Redis client with streams support
- `tokio` (v1.48.0) - Async runtime (currently unused, blocking API used)
- `anyhow` - Error handling
- `serde` / `serde_json` - Serialization

## Notes

- Edition 2024 Rust is used
- Currently uses synchronous Redis API (not async)
- Consumer groups automatically handle message distribution
- Messages persist in stream until explicitly deleted or trimmed
- Unacknowledged messages remain in PENDING state
