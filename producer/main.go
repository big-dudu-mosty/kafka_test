package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/IBM/sarama" // IBM 的 Kafka Go 客户端库
)

// Order 订单结构体 - 定义订单的数据结构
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
	// flag.String 用于定义字符串类型的命令行参数
	// 格式：flag.String(参数名, 默认值, 参数说明)
	brokersFlag := flag.String("brokers", "localhost:9092", "comma-separated Kafka broker addresses")
	topicFlag := flag.String("topic", "orders", "Kafka topic name")
	idFlag := flag.String("id", "", "Order ID")
	userFlag := flag.String("user", "", "User name/ID")
	itemFlag := flag.String("item", "", "Item name")
	priceFlag := flag.Float64("price", 0.0, "Item price") // Float64 类型参数
	qtyFlag := flag.Int("qty", 1, "Quantity")             // Int 类型参数
	flag.Parse()                                          // 解析所有命令行参数

	// ========== 第二步：验证必需参数 ==========
	// 检查订单ID和用户名是否提供（这两个是必需的）
	if *idFlag == "" || *userFlag == "" {
		fmt.Println("用法示例:")
		fmt.Println("  go run producer/main.go -brokers=localhost:9092 -topic=orders -id=ORDER-001 -user=alice -item=widget -price=9.99 -qty=2")
		os.Exit(1) // 退出程序，返回错误码1
	}

	// ========== 第三步：构建订单对象 ==========
	// 使用用户输入的参数创建一个订单实例
	order := Order{
		ID:        *idFlag,              // *idFlag 获取指针指向的实际值
		User:      *userFlag,
		Item:      *itemFlag,
		Price:     *priceFlag,
		Quantity:  *qtyFlag,
		CreatedAt: time.Now().Unix(), // 获取当前时间的Unix时间戳
	}

	// ========== 第四步：将订单转换为 JSON 格式 ==========
	// Kafka 发送的是字节数据，所以需要把订单对象序列化为 JSON 字节
	payload, err := json.Marshal(order)
	if err != nil {
		fmt.Fprintf(os.Stderr, "json marshal error: %v\n", err)
		os.Exit(1)
	}

	// ========== 第五步：配置并创建 Kafka 生产者 ==========
	// 将 broker 地址字符串按逗号分割成数组（例如："host1:9092,host2:9092" -> ["host1:9092", "host2:9092"]）
	brokers := strings.Split(*brokersFlag, ",")

	// 创建 Kafka 生产者配置
	config := sarama.NewConfig()
	// 设置为 true 表示生产者在成功发送消息后会返回成功确认
	// 这样我们才能知道消息是否真的发送成功了
	config.Producer.Return.Successes = true

	// 创建同步生产者（发送消息会阻塞等待，直到消息发送成功或失败）
	producer, err := sarama.NewSyncProducer(brokers, config)
	if err != nil {
		fmt.Fprintf(os.Stderr, "producer init error: %v\n", err)
		os.Exit(1)
	}
	// defer 确保在函数结束时关闭生产者连接，释放资源
	defer func() { _ = producer.Close() }()

	// ========== 第六步：构建并发送消息 ==========
	// 创建 Kafka 消息对象
	msg := &sarama.ProducerMessage{
		Topic: *topicFlag,                // 指定发送到哪个 topic
		Value: sarama.ByteEncoder(payload), // 消息内容（JSON 字节数据）
	}

	// 发送消息到 Kafka
	// 返回值：partition（消息被存储到哪个分区），offset（消息在该分区的偏移量/位置），err（错误信息）
	partition, offset, err := producer.SendMessage(msg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "send message error: %v\n", err)
		os.Exit(1)
	}

	// ========== 第七步：打印发送成功的信息 ==========
	// 输出消息发送成功的详细信息
	fmt.Printf("Order sent -> topic=%s partition=%d offset=%d\n", *topicFlag, partition, offset)
	// 解释：
	// - topic: 消息发送到的主题名称
	// - partition: Kafka 会把消息分配到不同的分区（类似于不同的队列）
	// - offset: 消息在这个分区中的位置编号（从0开始递增）
}
