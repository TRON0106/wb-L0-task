package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"wb-service/internal/storage"
	http_handler "wb-service/internal/transport/http"
	"wb-service/internal/transport/kafka"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
)

func main() {
	// --- Инициализация и Kafka Consumer (без изменений) ---
	connStr := "user=wb_order_user password=your_secure_password dbname=wb_orders_db host=localhost port=5433 sslmode=disable"
	storage, err := storage.New(connStr)
	if err != nil {
		log.Fatalf("Не удалось инициализировать хранилище: %v", err)
	}
	kafkaBrokers := []string{"localhost:9092"}
	kafkaTopic := "wb-orders"
	consumer := kafka.NewConsumer(kafkaBrokers, kafkaTopic, storage)
	go consumer.Start(context.Background())

	// --- HTTP Server (САМАЯ ФИНАЛЬНАЯ ВЕРСИЯ РОУТИНГА) ---
	router := chi.NewRouter()
	router.Use(middleware.Logger)
	router.Use(middleware.Recoverer)

	handler := http_handler.NewHandler(storage)

	// Регистрируем наш API-маршрут.
	router.Get("/api/order/{orderUID}", handler.GetOrderByUID)

	// Создаем обработчик для статичных файлов из папки 'web'
	fileServer := http.FileServer(http.Dir("./web"))

	// Используем `Mount` для обслуживания файлов.
	// Это самый правильный способ в Chi.
	// Он будет обслуживать файлы по пути '/', например /index.html
	router.Mount("/", fileServer)

	srv := &http.Server{
		Addr:    ":8080",
		Handler: router,
	}

	// --- Graceful Shutdown (без изменений) ---
	go func() {
		log.Println("Запуск HTTP-сервера на порту :8080")
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Ошибка при запуске HTTP-сервера: %v", err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	log.Println("Сервер останавливается...")

	consumer.Close()
	if err := srv.Shutdown(context.Background()); err != nil {
		log.Fatalf("Ошибка при остановке HTTP-сервера: %v", err)
	}

	log.Println("Сервер успешно остановлен.")
}
