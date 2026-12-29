package order

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/orderflow/internal/messaging"
	"example.com/orderflow/internal/platform/inbox"
)

const testDSN = "postgres://orderflow:orderflow-local@127.0.0.1:55441/orderflow?sslmode=disable"

func newTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := testDSN
	if override := os.Getenv("ORDERFLOW_TEST_DSN"); override != "" {
		dsn = override
	}
	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Skipf("postgres unavailable, skip integration test: %v", err)
	}
	if err := pool.Ping(context.Background()); err != nil {
		pool.Close()
		t.Skipf("postgres unavailable, skip integration test: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func randomID(prefix string) string {
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err != nil {
		panic(err)
	}
	return prefix + hex.EncodeToString(raw[:])
}

// command builds an order.create envelope for an OrderFlow order.
func command(t *testing.T, commandID, orderID string, lines []messaging.Line) CommandRecord {
	t.Helper()
	payload, err := json.Marshal(messaging.CreateOrderPayload{Lines: lines})
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	value, err := json.Marshal(messaging.Command{
		CommandID: commandID, CommandType: messaging.CreateOrderCommand, CommandVersion: 1,
		AggregateID: orderID, RequestedAt: time.Now().UTC(),
		CorrelationID: "checkout:" + orderID, Payload: payload,
	})
	if err != nil {
		t.Fatalf("marshal command: %v", err)
	}
	return CommandRecord{
		Topic: "order.commands.v1", Partition: 0, Offset: 1,
		Raw: value, Command: mustDecode(t, value),
	}
}

func mustDecode(t *testing.T, data []byte) messaging.Command {
	t.Helper()
	var command messaging.Command
	if err := json.Unmarshal(data, &command); err != nil {
		t.Fatalf("decode command: %v", err)
	}
	return command
}

func tableCounts(t *testing.T, pool *pgxpool.Pool, commandID, orderID string) (inboxRows, orderRows, outboxRows int) {
	t.Helper()
	ctx := context.Background()
	if err := pool.QueryRow(ctx,
		`SELECT count(*) FROM command_inbox WHERE consumer_name = 'order-command-v1' AND message_id = $1`,
		commandID).Scan(&inboxRows); err != nil {
		t.Fatalf("count inbox: %v", err)
	}
	if err := pool.QueryRow(ctx,
		`SELECT count(*) FROM orders WHERE id = $1`, orderID).Scan(&orderRows); err != nil {
		t.Fatalf("count orders: %v", err)
	}
	if err := pool.QueryRow(ctx,
		`SELECT count(*) FROM outbox_messages WHERE aggregate_id IN ($1, $2)`,
		orderID, commandID).Scan(&outboxRows); err != nil {
		t.Fatalf("count outbox: %v", err)
	}
	return
}

// TestHandleCreatesOrderAtomically: одна команда — ровно одна строка
// в command_inbox, один заказ и одно событие order.created в outbox.
func TestHandleCreatesOrderAtomically(t *testing.T) {
	pool := newTestPool(t)
	handler := NewCommandHandler(pool)
	ctx := context.Background()

	commandID := randomID("cmd-")
	orderID := randomID("order-test-")
	record := command(t, commandID, orderID, []messaging.Line{{SKU: "ITEM-001", Quantity: 1, UnitCents: 12900}})

	if err := handler.Handle(ctx, record); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	inboxRows, orderRows, outboxRows := tableCounts(t, pool, commandID, orderID)
	if inboxRows != 1 || orderRows != 1 || outboxRows != 1 {
		t.Fatalf("counts inbox=%d orders=%d outbox=%d, want 1/1/1", inboxRows, orderRows, outboxRows)
	}

	var topic, eventType, key string
	var payload []byte
	if err := pool.QueryRow(ctx, `
        SELECT topic, event_type, message_key, payload
        FROM outbox_messages WHERE aggregate_id = $1
    `, orderID).Scan(&topic, &eventType, &key, &payload); err != nil {
		t.Fatalf("read outbox row: %v", err)
	}
	if topic != "order.events.v1" || eventType != "order.created" || key != orderID {
		t.Fatalf("outbox topic=%s type=%s key=%s", topic, eventType, key)
	}
	var event messaging.Event
	if err := json.Unmarshal(payload, &event); err != nil {
		t.Fatalf("decode outbox event: %v", err)
	}
	if event.EventID == "" || event.AggregateVersion != 1 || event.CausationID != commandID {
		t.Fatalf("event envelope: %+v", event)
	}
}

func TestHandleRollsBackWhenOutboxInsertFails(t *testing.T) {
	pool := newTestPool(t)
	ctx := t.Context()
	orderID := randomID("order-outbox-rollback-")
	checkName := randomID("outbox_test_reject_")
	_, err := pool.Exec(ctx, `ALTER TABLE outbox_messages ADD CONSTRAINT `+checkName+
		` CHECK (aggregate_id <> '`+orderID+`')`)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := pool.Exec(context.Background(), `ALTER TABLE outbox_messages DROP CONSTRAINT `+checkName); err != nil {
			t.Error(err)
		}
	})

	commandID := randomID("cmd-outbox-rollback-")
	record := command(t, commandID, orderID, []messaging.Line{{SKU: "ITEM-001", Quantity: 1, UnitCents: 12900}})
	err = NewCommandHandler(pool).Handle(ctx, record)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "23514" || pgErr.ConstraintName != checkName {
		t.Fatalf("expected injected outbox constraint failure, got %v", err)
	}
	if i, o, x := tableCounts(t, pool, commandID, orderID); i != 0 || o != 0 || x != 0 {
		t.Fatalf("partial write after outbox failure: inbox/orders/outbox=%d/%d/%d, want 0/0/0", i, o, x)
	}
}

// TestHandleDuplicateRedelivery: повторная доставка той же команды
// не создаёт второй заказ и не публикует второе событие. Повтор
// ресериализован продюсером (другой traceparent, другой порядок ключей
// конверта) — по контракту payload_hash (docs/delivery-policy.md §3.3)
// ресериализация конверта не меняет хеш, дубликат распознаётся.
func TestHandleDuplicateRedelivery(t *testing.T) {
	pool := newTestPool(t)
	handler := NewCommandHandler(pool)
	ctx := context.Background()

	commandID := randomID("cmd-")
	orderID := randomID("order-test-")
	record := command(t, commandID, orderID, []messaging.Line{{SKU: "ITEM-001", Quantity: 1, UnitCents: 12900}})

	if err := handler.Handle(ctx, record); err != nil {
		t.Fatalf("first Handle: %v", err)
	}
	// Повтор с тем же логическим телом, но другим транспортным смещением
	// и ресериализованным конвертом — как при повторной отправке
	// продюсером после ребалансировки/краша перед CommitRecords.
	reserialized, err := reserializeEnvelope(t, record.Raw, "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")
	if err != nil {
		t.Fatalf("reserialize envelope: %v", err)
	}
	record.Offset = 99
	record.Raw = reserialized
	record.Command = mustDecode(t, reserialized)
	if err := handler.Handle(ctx, record); err != nil {
		t.Fatalf("second Handle (re-serialized envelope): %v (дубликат должен быть распознан, НЕ %v)", err, inbox.ErrMessageIDReused)
	}
	inboxRows, orderRows, outboxRows := tableCounts(t, pool, commandID, orderID)
	if inboxRows != 1 || orderRows != 1 || outboxRows != 1 {
		t.Fatalf("after redelivery counts inbox=%d orders=%d outbox=%d, want 1/1/1", inboxRows, orderRows, outboxRows)
	}
}

// reserializeEnvelope пересобирает конверт как продюсер-ретраер: ключи
// в другом порядке, добавлен traceparent.
func reserializeEnvelope(t *testing.T, raw []byte, traceparent string) ([]byte, error) {
	t.Helper()
	var generic map[string]any
	if err := json.Unmarshal(raw, &generic); err != nil {
		return nil, err
	}
	generic["traceparent"] = traceparent
	return json.Marshal(generic)
}

// TestHandleDetectsMessageIDReuse: другой payload под тем же command_id
// — нарушение контракта инбокса: ErrMessageIDReused, второго заказа и
// второго события нет.
func TestHandleDetectsMessageIDReuse(t *testing.T) {
	pool := newTestPool(t)
	handler := NewCommandHandler(pool)
	ctx := context.Background()

	commandID := randomID("cmd-")
	orderID := randomID("order-test-")
	first := command(t, commandID, orderID, []messaging.Line{{SKU: "ITEM-001", Quantity: 1, UnitCents: 12900}})
	if err := handler.Handle(ctx, first); err != nil {
		t.Fatalf("first Handle: %v", err)
	}

	// Тот же command_id и aggregate_id, другой payload.
	second := command(t, commandID, orderID, []messaging.Line{{SKU: "ITEM-002", Quantity: 2, UnitCents: 5000}})
	err := handler.Handle(ctx, second)
	if !errors.Is(err, inbox.ErrMessageIDReused) {
		t.Fatalf("expected inbox.ErrMessageIDReused, got %v", err)
	}
	inboxRows, orderRows, outboxRows := tableCounts(t, pool, commandID, orderID)
	if inboxRows != 1 || orderRows != 1 || outboxRows != 1 {
		t.Fatalf("after reuse counts inbox=%d orders=%d outbox=%d, want 1/1/1", inboxRows, orderRows, outboxRows)
	}
}

// TestHandleRejectsInvalidCommand: команда, нарушающая правила
// создания заказа, даёт штатный отказ order.create_rejected
// в order.results.v1 с ключом command_id и без создания заказа.
func TestHandleRejectsInvalidCommand(t *testing.T) {
	pool := newTestPool(t)
	handler := NewCommandHandler(pool)
	ctx := context.Background()

	commandID := randomID("cmd-")
	orderID := randomID("order-test-")
	// Нулевая цена позиции заказа — нарушение доменных правил.
	record := command(t, commandID, orderID, []messaging.Line{{SKU: "ITEM-001", Quantity: 1, UnitCents: 0}})

	if err := handler.Handle(ctx, record); err != nil {
		t.Fatalf("Handle rejected command: %v", err)
	}
	inboxRows, orderRows, outboxRows := tableCounts(t, pool, commandID, orderID)
	if inboxRows != 1 {
		t.Fatalf("inbox rows = %d, want 1", inboxRows)
	}
	if orderRows != 0 {
		t.Fatalf("orders rows = %d, want 0 for rejected command", orderRows)
	}
	if outboxRows != 1 {
		t.Fatalf("outbox rows = %d, want 1 rejection event", outboxRows)
	}

	var topic, eventType, key string
	var payload []byte
	if err := pool.QueryRow(ctx, `
        SELECT topic, event_type, message_key, payload
        FROM outbox_messages WHERE aggregate_id = $1
    `, commandID).Scan(&topic, &eventType, &key, &payload); err != nil {
		t.Fatalf("read rejection row: %v", err)
	}
	if topic != "order.results.v1" || eventType != "order.create_rejected" || key != commandID {
		t.Fatalf("rejection topic=%s type=%s key=%s", topic, eventType, key)
	}
	var envelope messaging.Event
	if err := json.Unmarshal(payload, &envelope); err != nil {
		t.Fatalf("decode rejection envelope: %v", err)
	}
	var reason struct {
		OrderID string `json:"order_id"`
		Reason  string `json:"reason"`
	}
	if err := json.Unmarshal(envelope.Payload, &reason); err != nil {
		t.Fatalf("decode rejection payload: %v", err)
	}
	if reason.Reason != "invalid_order" || reason.OrderID != orderID {
		t.Fatalf("rejection payload: %+v", reason)
	}
}

// TestHandleDuplicateRejectedCommand: повтор отклонённой команды не
// порождает второй результат в order.results.v1.
func TestHandleDuplicateRejectedCommand(t *testing.T) {
	pool := newTestPool(t)
	handler := NewCommandHandler(pool)
	ctx := context.Background()

	commandID := randomID("cmd-")
	orderID := randomID("order-test-")
	record := command(t, commandID, orderID, []messaging.Line{{SKU: "ITEM-001", Quantity: 0, UnitCents: 12900}})

	if err := handler.Handle(ctx, record); err != nil {
		t.Fatalf("first Handle: %v", err)
	}
	record.Offset = 55
	if err := handler.Handle(ctx, record); err != nil {
		t.Fatalf("second Handle: %v", err)
	}
	inboxRows, orderRows, outboxRows := tableCounts(t, pool, commandID, orderID)
	if inboxRows != 1 || orderRows != 0 || outboxRows != 1 {
		t.Fatalf("counts inbox=%d orders=%d outbox=%d, want 1/0/1", inboxRows, orderRows, outboxRows)
	}
}

// TestHandleConcurrentRedelivery: конкурентные повторы одной команды
// (краш без фиксации offset + параллельные доставки) дают ровно один
// бизнес-эффект благодаря атомарной транзакции и inbox.
func TestHandleConcurrentRedelivery(t *testing.T) {
	pool := newTestPool(t)
	handler := NewCommandHandler(pool)
	ctx := context.Background()

	commandID := randomID("cmd-")
	orderID := randomID("order-test-")
	record := command(t, commandID, orderID, []messaging.Line{{SKU: "ITEM-001", Quantity: 1, UnitCents: 12900}})

	const workers = 8
	var wg sync.WaitGroup
	errs := make([]error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(slot int) {
			defer wg.Done()
			local := record
			local.Offset = int64(slot)
			errs[slot] = handler.Handle(ctx, local)
		}(i)
	}
	wg.Wait()
	for slot, err := range errs {
		if err != nil {
			t.Fatalf("worker %d: %v", slot, err)
		}
	}
	inboxRows, orderRows, outboxRows := tableCounts(t, pool, commandID, orderID)
	if inboxRows != 1 || orderRows != 1 || outboxRows != 1 {
		t.Fatalf("concurrent redelivery counts inbox=%d orders=%d outbox=%d, want 1/1/1", inboxRows, orderRows, outboxRows)
	}
}
