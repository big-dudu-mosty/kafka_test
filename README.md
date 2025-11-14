# Kafka 学习项目 - Go 实现

> 🎓 个人学习 Kafka 的练手项目，包含详细的中文注释

## 📖 项目简介

这是一个用 Go 语言实现的 Kafka 消息队列学习项目，通过订单处理场景演示了 Kafka 的 Producer 和 Consumer 的基本使用。

**学习目标：**
- ✅ 理解 Kafka 的 Producer 和 Consumer 工作原理
- ✅ 掌握 Offset（偏移量）的概念和管理机制
- ✅ 理解简单消费者和 Consumer Group 的本质区别
- ✅ 学习 Kafka 如何通过 `__consumer_offsets` 记录消费进度
- ✅ 理解为什么生产环境必须使用 Consumer Group

## 🚀 快速开始

### 前置要求
- Docker & Docker Compose
- Go 1.20+

### 1. 启动 Kafka
```bash
docker-compose up -d
```

### 2. 创建 Topic（如果需要）
```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh \
  --create --topic orders \
  --partitions 2 \
  --replication-factor 1 \
  --bootstrap-server localhost:9092
```

### 3. 运行 Producer（发送消息）
```bash
cd producer
go run main.go -id=ORDER-001 -user=alice -item=laptop -price=999
```

### 4. 运行 Consumer Group（消费消息）
```bash
cd consumer-group-example
go run main.go -service="库存服务" -group="inventory-group"
```

## 📁 项目结构

```
.
├── producer/                  # 消息生产者
│   ├── main.go               # 详细中文注释，演示如何发送消息
│   ├── go.mod
│   └── go.sum
│
├── consumer/                  # 简单消费者（学习用）
│   ├── main.go               # 演示 OffsetNewest/Oldest 的区别
│   ├── go.mod
│   └── go.sum
│
├── consumer-group-example/    # Consumer Group 示例（推荐）
│   ├── main.go               # 真实场景用法，带 offset 自动管理
│   ├── go.mod
│   └── go.sum
│
├── 真实场景说明.md            # Kafka 原理和使用场景详解
├── 使用指南.md                # 完整的运行说明和常见问题
├── docker-compose.yml         # Kafka 本地环境配置
└── README.md                  # 本文件
```

## 🎯 核心知识点

### 1. Simple Consumer vs Consumer Group

| 特性 | Simple Consumer | Consumer Group |
|------|----------------|----------------|
| **Offset 记录** | ❌ 不记录 | ✅ 自动记录到 Kafka |
| **重启恢复** | ❌ 重新选择起点 | ✅ 从上次位置继续 |
| **启动顺序** | ⚠️ 需要先启动才能收消息 | ✅ 随时启动都不丢消息 |
| **多实例** | ❌ 不支持 | ✅ 自动负载均衡 |
| **适用场景** | 学习测试 | **生产环境** |
| **API** | `NewConsumer()` | `NewConsumerGroup()` |

### 2. Offset 管理机制（核心！）

```go
// Consumer Group 的关键代码（consumer-group-example/main.go:70）
session.MarkMessage(message, "")  // ⬅️ 记录消费进度

// Kafka 内部存储位置：__consumer_offsets topic
// 格式：[GroupID, Topic, Partition, Offset]
// 例如：inventory-group | orders | 0 | 10

// 重启后：
// 1. Consumer 启动："我是 inventory-group"
// 2. Kafka 查询："你上次读到 offset=10"
// 3. Consumer 从 offset=11 继续消费 ✅
```

### 3. 为什么要先启动 Simple Consumer？

**原因：** Simple Consumer 使用 `sarama.OffsetNewest`

```go
// consumer/main.go:85
pc, err := consumer.ConsumePartition(topic, partition, sarama.OffsetNewest)
//                                                      ↑
//                                    只读取"从现在开始"的新消息
```

**时间线对比：**

```
❌ 先 Producer 后 Consumer（看不到消息）
├─ T0: Producer 发送消息 → offset=0
├─ T1: Consumer 启动，使用 OffsetNewest
└─ T2: Consumer："我只要新消息"→ 从 offset=1 开始等待
       结果：offset=0 的消息错过了 ❌

✅ 先 Consumer 后 Producer（能看到消息）
├─ T0: Consumer 启动，使用 OffsetNewest → 等待新消息
├─ T1: Producer 发送消息 → offset=0
└─ T2: Consumer 收到 offset=0 ✅
```

**Consumer Group 不需要考虑顺序！**

```
✅ Consumer Group（任意顺序都行）
├─ T0: Producer 发送消息 → offset=0
├─ T1: （10秒后）Consumer Group 启动
└─ T2: Kafka："你是新 Group，Initial=OffsetOldest"
       Consumer Group："从 offset=0 开始读取" ✅
```

## 💡 实际演示

### 演示1：Simple Consumer（需要顺序）

```bash
# 终端1：先启动 consumer
cd consumer
go run main.go

# 终端2：再发送消息
cd producer
go run main.go -id=ORDER-001 -user=alice -item=laptop -price=999

# ✅ 终端1 会显示：已确认订单：id=ORDER-001 ...
```

### 演示2：Consumer Group（不需要顺序）

```bash
# 先发送消息（consumer 还没启动）
cd producer
go run main.go -id=ORDER-001 -user=alice -item=laptop -price=999

# 等待 10 秒...

# 再启动 consumer group
cd consumer-group-example
go run main.go -service="库存服务" -group="inventory-group"

# ✅ 依然能看到 ORDER-001！
```

### 演示3：重启后自动恢复进度

```bash
# 终端1：启动 consumer group
cd consumer-group-example
go run main.go -service="库存服务" -group="test-group"

# 终端2：发送消息
cd producer
go run main.go -id=ORDER-001 -user=alice -item=laptop -price=999
# 终端1 显示：✅ 处理订单 Offset=0

# 终端1：关闭 consumer（Ctrl+C）

# 终端2：发送第二条消息（consumer 已关闭）
go run main.go -id=ORDER-002 -user=bob -item=phone -price=699

# 终端1：重新启动 consumer
go run main.go -service="库存服务" -group="test-group"

# ✅ 只看到 ORDER-002（Offset=1）
# 原因：Kafka 记住了进度，从 offset=1 继续
```

### 演示4：多个服务独立消费

```bash
# 终端1：库存服务
cd consumer-group-example
go run main.go -service="库存服务" -group="inventory-group"

# 终端2：支付服务
cd consumer-group-example
go run main.go -service="支付服务" -group="payment-group"

# 终端3：发送消息
cd producer
go run main.go -id=ORDER-003 -user=charlie -item=tablet -price=599

# ✅ 两个服务都会收到 ORDER-003
# 原因：不同的 Group ID，独立消费
```

## 📚 学习文档

- **[使用指南.md](./使用指南.md)** - 完整的运行说明、常见问题和命令参考
- **[真实场景说明.md](./真实场景说明.md)** - Kafka 原理深入解析、生产环境最佳实践
- **[producer/main.go](./producer/main.go)** - Producer 详细中文注释
- **[consumer/main.go](./consumer/main.go)** - Simple Consumer 详细中文注释
- **[consumer-group-example/main.go](./consumer-group-example/main.go)** - Consumer Group 详细中文注释

## 🔧 技术栈

- **Go** 1.24
- **Kafka** 2.x
- **Sarama** v1.46.3 (IBM Kafka Go Client)
- **Docker** & Docker Compose

## ⚠️ 注意事项

### 1. 工作目录问题

每个子目录是独立的 Go 模块，**必须进入目录再运行**：

```bash
# ❌ 错误：在根目录运行
go run producer/main.go  # 找不到 go.mod

# ✅ 正确：进入子目录
cd producer
go run main.go
```

### 2. 端口配置

默认使用 `localhost:9092`，如果你的 Kafka 端口不同，需要指定：

```bash
go run main.go -brokers=localhost:9192 -id=ORDER-001 -user=alice
```

### 3. Topic 创建

如果 topic 不存在，可以手动创建：

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh \
  --create --topic orders \
  --partitions 2 \
  --replication-factor 1 \
  --bootstrap-server localhost:9092
```

## 🎓 学习收获

通过这个项目，我学到了：

1. **Offset 机制**
   - Kafka 通过 `__consumer_offsets` 内部 topic 记录每个 Consumer Group 的消费进度
   - 每个 Group 有独立的进度，互不干扰
   - 重启后自动从上次位置继续，不丢消息、不重复处理

2. **Consumer Group 的必要性**
   - Simple Consumer 每次启动都要重新选择起点（OffsetNewest/Oldest）
   - Consumer Group 自动管理 offset，适合生产环境
   - 支持多实例自动负载均衡和容错

3. **消息可靠性**
   - 通过 `session.MarkMessage()` 标记消息已处理
   - 配置 `AutoCommit.Enable = true` 自动提交 offset
   - Kafka 持久化存储 offset，即使服务崩溃也能恢复

4. **真实场景应用**
   - 库存服务、支付服务、通知服务可以独立消费同一条订单消息
   - 每个服务使用不同的 Group ID
   - 服务重启不影响其他服务，不会丢失消息

## 📖 参考资料

- [Kafka 官方文档](https://kafka.apache.org/documentation/)
- [Sarama GitHub](https://github.com/IBM/sarama)
- [Kafka Consumer Groups 详解](https://kafka.apache.org/documentation/#consumerconfigs)

## 🤝 贡献

这是个人学习项目，欢迎提出改进建议！

## 📄 许可

MIT License

---

⭐ 如果这个项目对你学习 Kafka 有帮助，欢迎 Star！
