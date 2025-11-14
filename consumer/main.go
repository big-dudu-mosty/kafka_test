package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/IBM/sarama" // IBM 的 Kafka Go 客户端库
)

// Order 订单结构体 - 必须和 producer 中的定义完全一致
type Order struct {
	ID        string  `json:"id"`         // 订单ID
	User      string  `json:"user"`       // 用户名/用户ID
	Item      string  `json:"item"`       // 商品名称
	Price     float64 `json:"price"`      // 商品价格
	Quantity  int     `json:"quantity"`   // 购买数量
	CreatedAt int64   `json:"created_at"` // 创建时间（Unix时间戳）
}

func main() {
	// ========== 第一步：解析命令行参数 ==========
	brokersFlag := flag.String("brokers", "localhost:9092", "comma-separated Kafka broker addresses")
	topicFlag := flag.String("topic", "orders", "Kafka topic name")
	flag.Parse() // 解析命令行参数

	// ========== 第二步：配置并创建 Kafka 消费者 ==========
	// 将 broker 地址字符串按逗号分割成数组
	brokers := strings.Split(*brokersFlag, ",")

	// 创建 Kafka 消费者配置
	config := sarama.NewConfig()
	// 设置为 true 表示当消费过程中出现错误时，会返回错误信息
	config.Consumer.Return.Errors = true

	// 创建消费者实例
	consumer, err := sarama.NewConsumer(brokers, config)
	if err != nil {
		fmt.Fprintf(os.Stderr, "consumer init error: %v\n", err)
		os.Exit(1)
	}
	// defer 确保在函数结束时关闭消费者连接，释放资源
	defer func() { _ = consumer.Close() }()

	// ========== 第三步：获取 topic 的所有分区 ==========
	// Kafka 的 topic 可以有多个分区（partition），每个分区是一个独立的消息队列
	// 我们需要知道这个 topic 有哪些分区，才能从所有分区消费消息
	partitions, err := consumer.Partitions(*topicFlag)
	if err != nil {
		fmt.Fprintf(os.Stderr, "partitions fetch error: %v\n", err)
		os.Exit(1)
	}

	// ========== 第四步：为每个分区创建消费者并开始消费 ==========
	// 遍历所有分区
	for _, p := range partitions {
		// 【重点】创建分区消费者
		// 参数说明：
		// - *topicFlag: 要消费的 topic 名称
		// - p: 分区编号
		// - sarama.OffsetNewest: 偏移量策略 ⚠️ 这是关键！
		//
		// 偏移量（Offset）说明：
		// - Kafka 中每条消息都有一个编号（offset），从 0 开始递增
		// - 例如：offset=0, 1, 2, 3, 4, 5...
		//
		// 三种偏移量策略：
		// 1. sarama.OffsetNewest（当前使用的）：
		//    - 只读取从现在开始的新消息
		//    - 忽略所有历史消息
		//    - 场景：如果 Kafka 里已经有消息 0, 1, 2，消费者启动后会从 offset=3 开始等待新消息
		//    - ⚠️ 这就是为什么要先启动 consumer 再启动 producer！
		//
		// 2. sarama.OffsetOldest：
		//    - 从最早的消息开始读取
		//    - 读取所有历史消息
		//    - 场景：如果 Kafka 里已经有消息 0, 1, 2，消费者会从 offset=0 开始读取所有消息
		//    - 💡 如果改用这个，就可以先启动 producer 再启动 consumer，也能看到消息
		//
		// 3. 指定具体数字（如 100）：
		//    - 从指定的 offset 开始读取
		//    - 例如：从 offset=100 开始读取后续的所有消息
		pc, err := consumer.ConsumePartition(*topicFlag, p, sarama.OffsetOldest)
		if err != nil {
			fmt.Fprintf(os.Stderr, "partition consume error: %v\n", err)
			continue // 如果某个分区消费失败，跳过该分区，继续处理其他分区
		}

		// ========== 第五步：启动 goroutine 处理消息 ==========
		// 为每个分区启动一个 goroutine（类似于线程）来并发处理消息
		// 这样多个分区可以同时消费消息，提高效率
		go func(pc sarama.PartitionConsumer) {
			// 持续从消息通道中读取消息
			// pc.Messages() 是一个通道（channel），producer 发来的消息会进入这个通道
			for msg := range pc.Messages() {
				// ========== 第六步：解析并打印消息 ==========
				// 创建一个空的订单对象
				var order Order
				// 将消息内容（JSON 字节数据）反序列化为 Order 对象
				_ = json.Unmarshal(msg.Value, &order)

				// 打印订单信息
				fmt.Printf("已确认订单：id=%s user=%s item=%s qty=%d price=%.2f created_at=%d\n",
					order.ID, order.User, order.Item, order.Quantity, order.Price, order.CreatedAt)
			}
		}(pc) // 将分区消费者作为参数传入 goroutine
	}

	// ========== 第七步：阻塞主程序，保持消费者运行 ==========
	// select {} 是一个空的 select 语句，会永久阻塞
	// 这样主程序不会退出，上面启动的 goroutine 可以持续消费消息
	// 如果不加这行，main 函数会立即结束，所有 goroutine 也会被终止
	select {}
}
