package main

import (
	"context"
	"encoding/json"
	"flag"

	// "fmt"

	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/IBM/sarama"
)

// Order 订单结构体
type Order struct {
	ID        string  `json:"id"`
	User      string  `json:"user"`
	Item      string  `json:"item"`
	Price     float64 `json:"price"`
	Quantity  int     `json:"quantity"`
	CreatedAt int64   `json:"created_at"`
}

// ConsumerGroupHandler 实现 sarama.ConsumerGroupHandler 接口
// 这是处理消息的核心逻辑
type ConsumerGroupHandler struct {
	serviceName string // 服务名称（如：库存服务、支付服务）
}

// Setup 在消费开始前调用
func (h ConsumerGroupHandler) Setup(sarama.ConsumerGroupSession) error {
	log.Printf("[%s] Consumer group session started", h.serviceName)
	return nil
}

// Cleanup 在消费结束后调用
func (h ConsumerGroupHandler) Cleanup(sarama.ConsumerGroupSession) error {
	log.Printf("[%s] Consumer group session ended", h.serviceName)
	return nil
}

// ConsumeClaim 处理消息的核心方法
func (h ConsumerGroupHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	// 持续消费消息
	for message := range claim.Messages() {
		// 解析订单数据
		var order Order
		if err := json.Unmarshal(message.Value, &order); err != nil {
			log.Printf("[%s] ❌ JSON 解析失败: %v", h.serviceName, err)
			continue
		}

		// 打印消费信息
		log.Printf("[%s] ✅ 处理订单 | Topic=%s Partition=%d Offset=%d | OrderID=%s User=%s Item=%s Qty=%d Price=%.2f",
			h.serviceName,
			message.Topic,
			message.Partition,
			message.Offset,
			order.ID, order.User, order.Item, order.Quantity, order.Price,
		)

		// 【关键】标记消息已处理
		// Kafka 会记住："这个消费者组已经处理到 offset=X 了"
		// 下次重启时，会从 offset=X+1 继续消费
		// 记录处理到那一条数据，方便下次重启时，从该位置继续消费
		session.MarkMessage(message, "")

		// 模拟业务处理
		// 在真实场景中，这里会调用业务逻辑：
		// - 库存服务：扣减库存
		// - 支付服务：处理支付
		// - 通知服务：发送通知
	}

	return nil
}

func main() {
	// ========== 第一步：解析命令行参数 ==========
	brokersFlag := flag.String("brokers", "localhost:9092", "Kafka broker 地址，多个用逗号分隔")
	topicFlag := flag.String("topic", "orders", "Kafka topic 名称")
	groupFlag := flag.String("group", "order-processor-group", "Consumer Group ID（消费者组ID）")
	serviceFlag := flag.String("service", "默认服务", "服务名称（用于日志标识）")
	flag.Parse()

	log.Printf("========== 启动 Kafka Consumer Group ==========")
	log.Printf("服务名称: %s", *serviceFlag)
	log.Printf("Consumer Group ID: %s", *groupFlag)
	log.Printf("Topic: %s", *topicFlag)
	log.Printf("Brokers: %s", *brokersFlag)

	// ========== 第二步：配置 Consumer Group ==========
	config := sarama.NewConfig()

	// 【重要】设置 Kafka 版本（根据你的 Kafka 版本调整）
	config.Version = sarama.V2_6_0_0

	// 【关键配置1】自动提交 offset
	// true = Kafka 会自动记住消费进度
	// false = 需要手动调用 MarkMessage
	config.Consumer.Offsets.AutoCommit.Enable = true //自动提交 offset

	// 【关键配置2】首次启动时的策略
	// 只在第一次启动、Kafka 还没有记录这个 group 的 offset 时生效
	// sarama.OffsetOldest = 从最早的消息开始（处理所有历史消息）
	// sarama.OffsetNewest = 从最新的消息开始（忽略历史消息）
	config.Consumer.Offsets.Initial = sarama.OffsetOldest //从最早的消息开始（处理所有历史消息）

	// 【关键配置3】返回错误
	config.Consumer.Return.Errors = true

	// 【关键配置4】负载均衡策略
	// 当有多个消费者实例时，如何分配 partition
	config.Consumer.Group.Rebalance.Strategy = sarama.BalanceStrategyRoundRobin

	// ========== 第三步：创建 Consumer Group ==========
	brokers := strings.Split(*brokersFlag, ",")

	// 创建消费者组
	// 参数说明：
	// - brokers: Kafka 地址列表
	// - *groupFlag: Consumer Group ID（同一个 group 内的消费者共享消费进度）
	// - config: 配置
	consumerGroup, err := sarama.NewConsumerGroup(brokers, *groupFlag, config)
	if err != nil {
		log.Fatalf("创建 Consumer Group 失败: %v", err)
	}
	defer consumerGroup.Close()

	// ========== 第四步：创建消息处理器 ==========
	handler := ConsumerGroupHandler{
		serviceName: *serviceFlag,
	}

	// ========== 第五步：启动消费循环 ==========
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 监听系统信号（Ctrl+C）以优雅退出
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)

	// 启动消费
	go func() {
		for {
			// Consume 会阻塞，直到收到取消信号
			// 即使消费者重启，Kafka 也会记住上次的 offset
			if err := consumerGroup.Consume(ctx, []string{*topicFlag}, handler); err != nil {
				log.Printf("消费错误: %v", err)
			}

			// 检查是否需要退出
			if ctx.Err() != nil {
				return
			}
		}
	}()

	log.Printf("✅ Consumer Group 已启动，等待消息...")
	log.Printf("💡 提示：")
	log.Printf("   1. 即使你先启动 producer 再启动这个 consumer，也不会丢消息")
	log.Printf("   2. 可以启动多个相同 group ID 的消费者实例，Kafka 会自动分配 partition")
	log.Printf("   3. 不同 group ID 的消费者可以独立消费同一个 topic")
	log.Printf("   4. 按 Ctrl+C 优雅退出")
	log.Printf("=============================================")

	// 等待退出信号
	<-signals
	log.Printf("收到退出信号，正在优雅关闭...")
	cancel()
	log.Printf("Consumer Group 已关闭")
}
