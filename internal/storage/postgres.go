package storage

import (
	"database/sql"
	"log"
	"sync"
	"wb-service/internal/model"

	"github.com/jmoiron/sqlx"
	_ "github.com/lib/pq" // Драйвер PostgreSQL
)

// Cache - структура для кэша в памяти
type Cache struct {
	sync.RWMutex
	orders map[string]model.Order
}

// Storage - структура, объединяющая подключение к БД и кэш
type Storage struct {
	db    *sqlx.DB
	cache *Cache
}

// New - конструктор для создания нового экземпляра Storage
func New(dataSourceName string) (*Storage, error) {
	// Подключаемся к базе данных
	db, err := sqlx.Connect("postgres", dataSourceName)
	if err != nil {
		return nil, err
	}

	// Проверяем, что соединение действительно установлено
	if err := db.Ping(); err != nil {
		return nil, err
	}

	// Создаем наше хранилище
	s := &Storage{
		db: db,
		cache: &Cache{
			orders: make(map[string]model.Order),
		},
	}

	// Восстанавливаем кэш при старте
	err = s.restoreCache()
	if err != nil {
		log.Printf("Не удалось восстановить кэш: %v", err)
		// Мы не возвращаем ошибку, так как сервис может работать и с пустым кэшем,
		// наполняя его по мере поступления новых заказов.
	}

	return s, nil
}

// restoreCache - загружает все заказы из БД в кэш
func (s *Storage) restoreCache() error {
	log.Println("Начинаем восстановление кэша из БД...")

	// 1. Получаем все заказы с их доставкой и оплатой
	var orders []model.Order
	// Этот сложный запрос объединяет данные из трех таблиц
	query := `
        SELECT
            o.order_uid, o.track_number, o.entry, o.locale, o.customer_id, o.date_created,
            d.name as "delivery.name", d.phone as "delivery.phone", d.zip as "delivery.zip", d.city as "delivery.city", d.address as "delivery.address", d.region as "delivery.region", d.email as "delivery.email",
            p.transaction as "payment.transaction", p.currency as "payment.currency", p.provider as "payment.provider", p.amount as "payment.amount", p.payment_dt as "payment.payment_dt", p.bank as "payment.bank", p.delivery_cost as "payment.delivery_cost", p.goods_total as "payment.goods_total", p.custom_fee as "payment.custom_fee"
        FROM orders AS o
        JOIN delivery AS d ON o.delivery_id = d.id
        JOIN payment AS p ON o.payment_transaction = p.transaction`

	err := s.db.Select(&orders, query)
	if err != nil {
		if err == sql.ErrNoRows {
			log.Println("В базе данных нет заказов для восстановления.")
			return nil
		}
		return err
	}

	// 2. Получаем все товары и связываем их с заказами
	var items []struct {
		OrderUID string `db:"order_uid"`
		model.Item
	}
	itemQuery := `
        SELECT
            oi.order_uid,
            i.chrt_id, i.track_number, i.price, i.rid, i.name, i.sale, i.size, i.total_price, i.nm_id, i.brand, i.status
        FROM order_items AS oi
        JOIN items AS i ON oi.item_chrt_id = i.chrt_id`

	err = s.db.Select(&items, itemQuery)
	if err != nil && err != sql.ErrNoRows {
		return err
	}

	// Создаем временную карту для быстрой сборки
	ordersMap := make(map[string]*model.Order)
	for i := range orders {
		ordersMap[orders[i].OrderUID] = &orders[i]
	}

	for _, item := range items {
		if order, ok := ordersMap[item.OrderUID]; ok {
			order.Items = append(order.Items, item.Item)
		}
	}

	// 3. Сохраняем собранные заказы в кэш
	s.cache.Lock()
	defer s.cache.Unlock()
	for _, order := range orders {
		s.cache.orders[order.OrderUID] = order
	}

	log.Printf("Кэш успешно восстановлен. Загружено %d заказов.", len(s.cache.orders))
	return nil
}

// GetOrderByUID - получает заказ из кэша по его UID
func (s *Storage) GetOrderByUID(orderUID string) (model.Order, bool) {
	s.cache.RLock() // Блокировка на чтение
	defer s.cache.RUnlock()
	order, found := s.cache.orders[orderUID]
	return order, found
}

// ... (здесь идет остальной код файла postgres.go) ...

// SaveOrder сохраняет заказ в БД и в кэш (САМЫЙ НАДЕЖНЫЙ ВАРИАНТ)
func (s *Storage) SaveOrder(order model.Order) error {
	tx, err := s.db.Beginx()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// 1. Вставляем Delivery. Этот код был всегда рабочим.
	deliveryQuery := `INSERT INTO delivery (name, phone, zip, city, address, region, email)
                     VALUES (:name, :phone, :zip, :city, :address, :region, :email) RETURNING id`
	var deliveryID int
	rows, err := tx.NamedQuery(deliveryQuery, order.Delivery)
	if err != nil {
		return err
	}
	if rows.Next() {
		rows.Scan(&deliveryID)
	}
	rows.Close()

	// 2. Вставляем Payment
	paymentQuery := `INSERT INTO payment (transaction, request_id, currency, provider, amount, payment_dt, bank, delivery_cost, goods_total, custom_fee)
                     VALUES (:transaction, :request_id, :currency, :provider, :amount, :payment_dt, :bank, :delivery_cost, :goods_total, :custom_fee)
                     ON CONFLICT (transaction) DO NOTHING`
	_, err = tx.NamedExec(paymentQuery, order.Payment)
	if err != nil {
		return err
	}

	// 3. Вставляем Order, используя позиционные параметры, чтобы избежать ошибок
	orderQuery := `INSERT INTO orders (order_uid, track_number, entry, delivery_id, payment_transaction, locale, internal_signature, customer_id, delivery_service, shardkey, sm_id, date_created, oof_shard)
                   VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
                   ON CONFLICT (order_uid) DO NOTHING`
	_, err = tx.Exec(orderQuery,
		order.OrderUID, order.TrackNumber, order.Entry, deliveryID, order.Payment.Transaction, order.Locale,
		order.InternalSignature, order.CustomerID, order.DeliveryService, order.Shardkey,
		order.SmID, order.DateCreated, order.OofShard)
	if err != nil {
		return err
	}

	// 4. Вставляем Items и их связи
	itemQuery := `INSERT INTO items (chrt_id, track_number, price, rid, name, sale, size, total_price, nm_id, brand, status)
                  VALUES (:chrt_id, :track_number, :price, :rid, :name, :sale, :size, :total_price, :nm_id, :brand, :status)
                  ON CONFLICT (chrt_id) DO NOTHING`
	orderItemQuery := `INSERT INTO order_items (order_uid, item_chrt_id) VALUES ($1, $2)
                       ON CONFLICT (order_uid, item_chrt_id) DO NOTHING`
	for _, item := range order.Items {
		_, err = tx.NamedExec(itemQuery, item)
		if err != nil {
			return err
		}
		_, err = tx.Exec(orderItemQuery, order.OrderUID, item.ChrtID)
		if err != nil {
			return err
		}
	}

	// Коммитим транзакцию
	if err := tx.Commit(); err != nil {
		return err
	}

	// Обновляем кэш
	s.cache.Lock()
	s.cache.orders[order.OrderUID] = order
	s.cache.Unlock()

	log.Printf("Заказ %s успешно сохранен.", order.OrderUID)
	return nil
}
