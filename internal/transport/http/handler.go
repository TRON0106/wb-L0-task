package http

import (
	"encoding/json"
	"net/http"
	"wb-service/internal/storage"

	"github.com/go-chi/chi/v5"
)

// Handler - структура для обработчиков HTTP
type Handler struct {
	storage *storage.Storage
}

// NewHandler - конструктор для создания нового экземпляра Handler
func NewHandler(s *storage.Storage) *Handler {
	return &Handler{
		storage: s,
	}
}

// GetOrderByUID обрабатывает запрос на получение заказа по его UID
func (h *Handler) GetOrderByUID(w http.ResponseWriter, r *http.Request) {
	// Получаем orderUID из URL-параметра.
	// chi любезно предоставляет нам этот простой способ.
	orderUID := chi.URLParam(r, "orderUID")
	if orderUID == "" {
		http.Error(w, "Order UID is required", http.StatusBadRequest)
		return
	}

	// Ищем заказ в нашем хранилище (в кэше)
	order, found := h.storage.GetOrderByUID(orderUID)
	if !found {
		// Если не нашли, отправляем ошибку 404 Not Found
		http.Error(w, "Order not found", http.StatusNotFound)
		return
	}

	// Если нашли, то кодируем нашу Go-структуру в JSON
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	err := json.NewEncoder(w).Encode(order)
	if err != nil {
		// Если произошла ошибка при кодировании, сообщаем об этом
		http.Error(w, "Failed to encode order to JSON", http.StatusInternalServerError)
		return
	}
}
