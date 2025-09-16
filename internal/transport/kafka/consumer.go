package kafka

import (
	"context"
	"encoding/json"
	"log"
	"wb-service/internal/model"
	"wb-service/internal/storage"

	"github.com/segmentio/kafka-go"
)

// Consumer - структура для нашего Kafka-клиента
type Consumer struct {
	reader  *kafka.Reader
	storage *storage.Storage
}

// NewConsumer - конструктор для создания нового экземпляра Consumer
func NewConsumer(brokers []string, topic string, s *storage.Storage) *Consumer {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: brokers,
		Topic:   topic,
		GroupID: "wb-orders-group",
	})
	return &Consumer{
		reader:  reader,
		storage: s,
	}
}

// Start - запускает бесконечный цикл чтения сообщений
func (c *Consumer) Start(ctx context.Context) {
	log.Println("Запуск Kafka-консьюмера...")
	for {
		msg, err := c.reader.ReadMessage(ctx)
		if err != nil {
			log.Printf("Ошибка при чтении сообщения из Kafka: %v", err)
			break
		}

		log.Printf("Получено новое сообщение. Начинаем обработку...")

		var order model.Order
		// Пытаемся распарсить JSON в нашу структуру Order
		if err := json.Unmarshal(msg.Value, &order); err != nil {
			log.Printf("Ошибка парсинга JSON: %v. Сообщение: %s", err, string(msg.Value))
			// Игнорируем невалидное сообщение
			continue
		}

		// TODO: Добавить валидацию данных заказа

		// Сохраняем заказ в БД и кэш
		if err := c.storage.SaveOrder(order); err != nil {
			log.Printf("Ошибка при сохранении заказа %s: %v", order.OrderUID, err)
			// Здесь может быть логика повторной обработки
			continue
		}
	}
}

// Close - закрывает соединение с Kafka
func (c *Consumer) Close() {
	if err := c.reader.Close(); err != nil {
		log.Printf("Ошибка при закрытии Kafka-ридера: %v", err)
	}
}
