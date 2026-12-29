// CommandHandler применяет команды консьюмера команд атомарно.
//
// В OrderFlow команда order.create запрашивает создание заказа. Одна транзакция
// PostgreSQL (ReadCommitted) фиксирует одновременно три факта:
// регистрацию команды в inbox (patтерн Inbox), применение бизнес-эффекта
// (создание заказа) и подготовку доменного события в outbox
// (паттерн Transactional Outbox). Откат транзакции не оставляет
// ни одного из них; коммит — делает все три одновременно видимыми.
package order

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/orderflow/internal/messaging"
	"example.com/orderflow/internal/platform/inbox"
)

// ErrMalformedPayload — payload внутри валидного конверта не читается
// как CreateOrderPayload. В отличие от штатного доменного отказа это
// постоянное повреждение конкретной записи: ретраи не изменят её байты,
// консьюмер классифицирует ошибку как poison (skip+алерт).
var ErrMalformedPayload = errors.New("malformed command payload")

// CommandRecord — доставленная запись Kafka в терминах обработчика.
type CommandRecord struct {
	Topic     string
	Partition int32
	Offset    int64
	Raw       []byte
	Command   messaging.Command
}

// CommandHandler выполняет атомарную обработку команды на пуле pgx.
type CommandHandler struct {
	pool *pgxpool.Pool
}

// outgoing — подготовленное к записи в outbox сообщение: конверт,
// топик публикации и ключ партиционирования.
type outgoing struct {
	Event messaging.Event
	Topic string
	Key   string
}

func NewCommandHandler(pool *pgxpool.Pool) *CommandHandler {
	return &CommandHandler{pool: pool}
}

// Handle обрабатывает одну доставленную команду в единой транзакции:
// inbox.Register + applyCreate + INSERT в outbox_messages. Штатный
// доменный отказ (например, нулевая цена позиции заказа) публикуется
// событием order.create_rejected
// в топик order.results.v1 в той же транзакции; повторная доставка
// команды не порождает второй результат благодаря inbox.
func (h *CommandHandler) Handle(ctx context.Context, record CommandRecord) error {
	tx, err := h.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return fmt.Errorf("begin command transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	hash, err := commandHash(record.Command)
	if err != nil {
		return fmt.Errorf("fingerprint command: %w", err)
	}
	duplicate, err := inbox.Register(
		ctx, tx, "order-command-v1", record.Command.CommandID, hash,
		inbox.Position{Topic: record.Topic, Partition: record.Partition, Offset: record.Offset},
	)
	if err != nil {
		return err
	}
	if duplicate {
		return tx.Commit(ctx)
	}

	message, err := h.applyCreate(ctx, tx, record.Command)
	if err != nil {
		return err
	}
	encoded, err := json.Marshal(message.Event)
	if err != nil {
		return fmt.Errorf("encode outbox message: %w", err)
	}
	headers := map[string]string{
		"content-type": "application/json",
		"message-type": message.Event.EventType,
	}
	headerJSON, err := json.Marshal(headers)
	if err != nil {
		return err
	}

	_, err = tx.Exec(ctx, `
        INSERT INTO outbox_messages (
            id, aggregate_id, aggregate_version, topic, message_key,
            event_type, event_version, payload, headers
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
    `, message.Event.EventID, message.Event.AggregateID,
		message.Event.AggregateVersion, message.Topic, message.Key,
		message.Event.EventType, message.Event.EventVersion, encoded, headerJSON)
	if err != nil {
		return fmt.Errorf("insert outbox: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit command transaction: %w", err)
	}
	return nil
}

// applyCreate проверяет данные заказа и создаёт его.
// Некорректная команда — не ошибка транспорта, а явный результат:
// отклонённая команда не порождает доменное событие агрегата
// с фиктивной версией 0.
func (h *CommandHandler) applyCreate(
	ctx context.Context,
	tx pgx.Tx,
	command messaging.Command,
) (outgoing, error) {
	var payload messaging.CreateOrderPayload
	if err := json.Unmarshal(command.Payload, &payload); err != nil {
		return outgoing{}, fmt.Errorf("%w: decode create payload: %v", ErrMalformedPayload, err)
	}

	lines := make([]Line, 0, len(payload.Lines))
	for _, line := range payload.Lines {
		lines = append(lines, Line{
			SKU: line.SKU, Quantity: line.Quantity, UnitCents: line.UnitCents,
		})
	}
	value, domainErr := New(command.AggregateID, lines)
	if domainErr != nil {
		return rejectedResult(command, "invalid_order")
	}

	linesJSON, err := json.Marshal(value.Lines())
	if err != nil {
		return outgoing{}, err
	}
	tag, err := tx.Exec(ctx, `
        INSERT INTO orders (id, status, version, total_cents, lines)
        VALUES ($1, $2, $3, $4, $5)
        ON CONFLICT (id) DO NOTHING
    `, value.ID(), value.Status(), value.Version(), value.TotalCents(), linesJSON)
	if err != nil {
		return outgoing{}, fmt.Errorf("insert order: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return rejectedResult(command, "order_already_exists")
	}

	createdPayload, err := json.Marshal(map[string]any{
		"status": value.Status(), "total_cents": value.TotalCents(), "lines": value.Lines(),
	})
	if err != nil {
		return outgoing{}, err
	}
	return domainEvent(command, "order.created", value.Version(), createdPayload)
}

// domainEvent собирает конверт события о заказе. EventID генерируется
// здесь, один раз, до записи в outbox: при повторных попытках отправки
// релеем он остаётся прежним.
func domainEvent(
	command messaging.Command,
	eventType string,
	aggregateVersion int64,
	payload []byte,
) (outgoing, error) {
	eventID, err := newEventID()
	if err != nil {
		return outgoing{}, err
	}
	event := messaging.Event{
		EventID: eventID, EventType: eventType, EventVersion: 1,
		AggregateID: command.AggregateID, AggregateVersion: aggregateVersion,
		OccurredAt: time.Now().UTC(), CorrelationID: command.CorrelationID,
		CausationID: command.CommandID, Traceparent: command.Traceparent,
		Payload: payload,
	}
	return outgoing{Event: event, Topic: "order.events.v1", Key: command.AggregateID}, nil
}

// rejectedResult описывает штатный отказ по бизнес-правилам: событие
// уходит в order.results.v1, ключ — command_id команды, идентификатор
// заказа передаётся внутри payload.
func rejectedResult(command messaging.Command, reason string) (outgoing, error) {
	payload, err := json.Marshal(map[string]string{
		"order_id": command.AggregateID,
		"reason":   reason,
	})
	if err != nil {
		return outgoing{}, err
	}
	eventID, err := newEventID()
	if err != nil {
		return outgoing{}, err
	}
	event := messaging.Event{
		EventID: eventID, EventType: "order.create_rejected", EventVersion: 1,
		AggregateID: command.CommandID, AggregateVersion: 1,
		OccurredAt: time.Now().UTC(), CorrelationID: command.CorrelationID,
		CausationID: command.CommandID, Traceparent: command.Traceparent,
		Payload: payload,
	}
	return outgoing{Event: event, Topic: "order.results.v1", Key: command.CommandID}, nil
}

// newEventID делегирует генерацию в messaging.NewEventID (crypto/rand).
func newEventID() (string, error) {
	return messaging.NewEventID()
}

// commandHash — детерминированный отпечаток логической команды для
// payload_hash инбокса. Контракт (docs/delivery-policy.md §3.3):
// повтор = та же логическая команда; ресериализация конверта не меняет
// хеш. Хеш — SHA-256 канонического маршалинга
// {command_id, aggregate_id, payload}, где payload канонизируется
// (декодирование в generic-значение и обратно: ключи отсортированы,
// незначащие пробелы убраны). Поэтому повторная доставка той же команды
// с другим traceparent, порядком полей конверта или форматированием
// payload распознаётся как дубликат, а другой payload под тем же
// command_id даёт другой хеш — ErrMessageIDReused.
func commandHash(command messaging.Command) ([]byte, error) {
	payload, err := canonicalJSON(command.Payload)
	if err != nil {
		return nil, fmt.Errorf("canonicalize payload: %w", err)
	}
	fingerprint := struct {
		CommandID   string          `json:"command_id"`
		AggregateID string          `json:"aggregate_id"`
		Payload     json.RawMessage `json:"payload"`
	}{CommandID: command.CommandID, AggregateID: command.AggregateID, Payload: payload}
	encoded, err := json.Marshal(fingerprint)
	if err != nil {
		return nil, fmt.Errorf("marshal fingerprint: %w", err)
	}
	sum := sha256.Sum256(encoded)
	return sum[:], nil
}

// canonicalJSON приводит JSON к канонической форме: map-ключи
// сортируются, незначащие пробелы исчезают. UseNumber сохраняет
// числовые литералы без искажений через float64.
func canonicalJSON(data []byte) ([]byte, error) {
	if len(bytes.TrimSpace(data)) == 0 {
		return nil, errors.New("payload is empty")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	return json.Marshal(value)
}
