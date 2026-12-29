package inbox

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// testDSN возвращает строку подключения к учебному стенду ПКП-6.
// Тесты интеграционные и требуют запущенный postgres compose-проекта.
const testDSN = "postgres://orderflow:orderflow-local@127.0.0.1:55441/orderflow?sslmode=disable"

func newTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	if dsn := os.Getenv("ORDERFLOW_TEST_DSN"); dsn != "" {
		return openPool(t, dsn)
	}
	return openPool(t, testDSN)
}

func openPool(t *testing.T, dsn string) *pgxpool.Pool {
	t.Helper()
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

// TestRegisterNewMessage фиксирует первое поступление сообщения:
// регистрация возвращает duplicate=false и строку реестра.
func TestRegisterNewMessage(t *testing.T) {
	pool := newTestPool(t)
	ctx := context.Background()
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback(ctx)

	messageID := randomID("cmd-order-")
	duplicate, err := Register(ctx, tx, "order-command-v1", messageID, []byte{1, 2, 3},
		Position{Topic: "order.commands.v1", Partition: 1, Offset: 42})
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	if duplicate {
		t.Fatal("first delivery reported as duplicate")
	}
}

// TestRegisterDuplicateSamePayload: штатная повторная доставка команды
// создания заказа с тем же телом — duplicate=true.
func TestRegisterDuplicateSamePayload(t *testing.T) {
	pool := newTestPool(t)
	ctx := context.Background()
	messageID := randomID("cmd-order-")
	hash := []byte("payload-hash-1")

	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	duplicate, err := Register(ctx, tx, "order-command-v1", messageID, hash,
		Position{Topic: "order.commands.v1", Partition: 0, Offset: 7})
	if err != nil {
		t.Fatalf("first Register: %v", err)
	}
	if duplicate {
		t.Fatal("first delivery reported as duplicate")
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	tx2, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		t.Fatalf("begin second: %v", err)
	}
	defer tx2.Rollback(ctx)
	duplicate, err = Register(ctx, tx2, "order-command-v1", messageID, hash,
		Position{Topic: "order.commands.v1", Partition: 0, Offset: 8})
	if err != nil {
		t.Fatalf("second Register: %v", err)
	}
	if !duplicate {
		t.Fatal("redelivery not detected as duplicate")
	}
}

// TestRegisterDuplicateChangedPayload: тот же message_id с другим телом —
// нарушение контракта, Register обязан вернуть ErrMessageIDReused.
func TestRegisterDuplicateChangedPayload(t *testing.T) {
	pool := newTestPool(t)
	ctx := context.Background()
	messageID := randomID("cmd-order-")

	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := Register(ctx, tx, "order-command-v1", messageID, []byte("original order"),
		Position{Topic: "order.commands.v1", Partition: 2, Offset: 9}); err != nil {
		t.Fatalf("first Register: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	tx2, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		t.Fatalf("begin second: %v", err)
	}
	defer tx2.Rollback(ctx)
	_, err = Register(ctx, tx2, "order-command-v1", messageID, []byte("tampered order"),
		Position{Topic: "order.commands.v1", Partition: 2, Offset: 10})
	if !errors.Is(err, ErrMessageIDReused) {
		t.Fatalf("err = %v, want ErrMessageIDReused", err)
	}
}

// TestRegisterIsolatedPerConsumer: один и тот же message_id у разных
// консьюмеров — разные строки реестра (PK составной).
func TestRegisterIsolatedPerConsumer(t *testing.T) {
	pool := newTestPool(t)
	ctx := context.Background()
	messageID := randomID("cmd-order-")

	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback(ctx)
	if _, err := Register(ctx, tx, "order-command-v1", messageID, []byte("a"),
		Position{Topic: "order.commands.v1", Partition: 0, Offset: 1}); err != nil {
		t.Fatalf("register consumer 1: %v", err)
	}
	duplicate, err := Register(ctx, tx, "projection-order-v1", messageID, []byte("a"),
		Position{Topic: "order.events.v1", Partition: 0, Offset: 1})
	if err != nil {
		t.Fatalf("register consumer 2: %v", err)
	}
	if duplicate {
		t.Fatal("second consumer must not see first consumer's message_id")
	}
}
