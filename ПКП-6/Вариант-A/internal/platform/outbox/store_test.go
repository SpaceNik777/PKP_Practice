package outbox

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const testDSN = "postgres://orderflow:orderflow-local@127.0.0.1:55441/orderflow?sslmode=disable"

// claimLimit — размер пачки Claim в тестах: заведомо больше числа строк,
// которые может оставить предыдущий прогон (см. cleanup в insertMessage).
const claimLimit = 100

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

func insertMessage(t *testing.T, pool *pgxpool.Pool, id, aggregate string, version int64, opts ...func(*row)) Message {
	t.Helper()
	r := row{topic: "order.events.v1", key: aggregate, eventType: "order.created"}
	for _, opt := range opts {
		opt(&r)
	}
	_, err := pool.Exec(context.Background(), `
        INSERT INTO outbox_messages (
            id, aggregate_id, aggregate_version, topic, message_key,
            event_type, event_version, payload, headers,
            published_at, attempts, next_attempt_at, locked_by, locked_until
	) VALUES ($1, $2, $3, $4, $5, $6, 1, '{"event_id":"x"}'::jsonb, '{}'::jsonb, $7, $8, COALESCE($9, now()), $10, $11)
    `, id, aggregate, version, r.topic, r.key, r.eventType,
		r.publishedAt, r.attempts, r.nextAttemptAt, r.lockedBy, r.lockedUntil)
	if err != nil {
		t.Fatalf("insert outbox message: %v", err)
	}
	// Тесты пакета делят одну БД: без очистки остатки предыдущих прогонов
	// (истёкшие аренды, наступившие next_attempt_at) вытесняют новые
	// сообщения из LIMIT выборки Claim и делают прогон зависимым от истории.
	t.Cleanup(func() {
		_, err := pool.Exec(context.Background(), `DELETE FROM outbox_messages WHERE id = $1`, id)
		if err != nil {
			t.Logf("cleanup outbox message %s: %v", id, err)
		}
	})
	return Message{ID: id, AggregateID: aggregate, Topic: r.topic, Key: r.key, EventType: r.eventType}
}

type row struct {
	topic         string
	key           string
	eventType     string
	publishedAt   *time.Time
	attempts      int
	nextAttemptAt *time.Time
	lockedBy      *string
	lockedUntil   *time.Time
}

func published() func(*row) {
	now := time.Now().UTC()
	return func(r *row) { r.publishedAt = &now }
}

func attempts(n int) func(*row) {
	return func(r *row) { r.attempts = n }
}

func nextAttempt(d time.Duration) func(*row) {
	at := time.Now().UTC().Add(d)
	return func(r *row) { r.nextAttemptAt = &at }
}

func locked(owner string, until time.Duration) func(*row) {
	at := time.Now().UTC().Add(until)
	o := owner
	return func(r *row) { r.lockedBy = &o; r.lockedUntil = &at }
}

// TestClaimReturnsReadyMessages: релей захватывает готовые сообщения
// и проставляет аренду под своего владельца.
func TestClaimReturnsReadyMessages(t *testing.T) {
	pool := newTestPool(t)
	store := NewStore(pool)
	ctx := context.Background()
	owner := "relay-test-1"

	first := insertMessage(t, pool, randomID("obx-"), randomID("order-"), 1)
	second := insertMessage(t, pool, randomID("obx-"), randomID("order-"), 1)

	claimed, err := store.Claim(ctx, owner, claimLimit, time.Minute)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	got := map[string]bool{}
	for _, m := range claimed {
		if m.ID == first.ID || m.ID == second.ID {
			got[m.ID] = true
		}
		if m.Headers == nil {
			t.Fatalf("headers not decoded for %s", m.ID)
		}
	}
	if !got[first.ID] || !got[second.ID] {
		t.Fatalf("ready messages not claimed: got %v", got)
	}

	var lockedBy string
	if err := pool.QueryRow(ctx,
		`SELECT locked_by FROM outbox_messages WHERE id = $1`, first.ID).Scan(&lockedBy); err != nil {
		t.Fatalf("read locked_by: %v", err)
	}
	if lockedBy != owner {
		t.Fatalf("locked_by = %q, want %q", lockedBy, owner)
	}
}

// TestClaimSkipsFreshLease: сообщение с действующей арендой не
// захватывается вторым релеем.
func TestClaimSkipsFreshLease(t *testing.T) {
	pool := newTestPool(t)
	store := NewStore(pool)
	ctx := context.Background()

	id := insertMessage(t, pool, randomID("obx-"), randomID("order-"), 1, locked("relay-other", time.Hour))

	claimed, err := store.Claim(ctx, "relay-test-2", claimLimit, time.Minute)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	for _, m := range claimed {
		if m.ID == id.ID {
			t.Fatalf("message %s claimed despite fresh lease of relay-other", id.ID)
		}
	}
}

// TestClaimPicksExpiredLease: после истечения аренды запись снова
// доступна — краш релея в момент публикации не блокирует очередь.
func TestClaimPicksExpiredLease(t *testing.T) {
	pool := newTestPool(t)
	store := NewStore(pool)
	ctx := context.Background()

	id := insertMessage(t, pool, randomID("obx-"), randomID("order-"), 1, locked("relay-dead", -time.Second))

	claimed, err := store.Claim(ctx, "relay-test-3", claimLimit, time.Minute)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	found := false
	for _, m := range claimed {
		if m.ID == id.ID {
			found = true
		}
	}
	if !found {
		t.Fatalf("message %s with expired lease not claimed", id.ID)
	}
}

// TestClaimRespectsOrdering: старшая версия агрегата не захватывается,
// пока младшая не опубликована — защита порядка событий заказа.
func TestClaimRespectsOrdering(t *testing.T) {
	pool := newTestPool(t)
	store := NewStore(pool)
	ctx := context.Background()
	aggregate := randomID("order-")

	v1 := insertMessage(t, pool, randomID("obx-"), aggregate, 1)
	v2 := insertMessage(t, pool, randomID("obx-"), aggregate, 2)

	claimed, err := store.Claim(ctx, "relay-test-4", claimLimit, time.Minute)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	sawV1, sawV2 := false, false
	for _, m := range claimed {
		if m.ID == v1.ID {
			sawV1 = true
		}
		if m.ID == v2.ID {
			sawV2 = true
		}
	}
	if !sawV1 {
		t.Fatalf("version 1 not claimed: %+v", claimed)
	}
	if sawV2 {
		t.Fatal("version 2 claimed while version 1 is still unpublished")
	}

	if err := store.MarkPublished(ctx, "relay-test-4", v1.ID); err != nil {
		t.Fatalf("MarkPublished v1: %v", err)
	}
	claimed, err = store.Claim(ctx, "relay-test-4", claimLimit, time.Minute)
	if err != nil {
		t.Fatalf("Claim after v1 published: %v", err)
	}
	sawV2 = false
	for _, m := range claimed {
		if m.ID == v2.ID {
			sawV2 = true
		}
	}
	if !sawV2 {
		t.Fatal("version 2 not claimed after version 1 published")
	}
}

// TestMarkPublishedOwnerGuard: разметить публикацию может только
// владелец аренды; чужой вызов получает ошибку lease lost.
func TestMarkPublishedOwnerGuard(t *testing.T) {
	pool := newTestPool(t)
	store := NewStore(pool)
	ctx := context.Background()

	id := insertMessage(t, pool, randomID("obx-"), randomID("order-"), 1)

	if _, err := store.Claim(ctx, "relay-owner", claimLimit, time.Minute); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if err := store.MarkPublished(ctx, "relay-imposter", id.ID); err == nil {
		t.Fatal("MarkPublished by imposter owner must fail")
	}
	if err := store.MarkPublished(ctx, "relay-owner", id.ID); err != nil {
		t.Fatalf("MarkPublished by lease owner: %v", err)
	}
	// Повторная разметка того же сообщения — уже не владелец аренды.
	if err := store.MarkPublished(ctx, "relay-owner", id.ID); err == nil {
		t.Fatal("second MarkPublished must fail")
	}

	var published bool
	if err := pool.QueryRow(ctx,
		`SELECT published_at IS NOT NULL FROM outbox_messages WHERE id = $1`, id.ID).Scan(&published); err != nil {
		t.Fatalf("read published_at: %v", err)
	}
	if !published {
		t.Fatal("published_at not set")
	}
}

// TestMarkFailedBackoffAndTruncation: attempts растёт, next_attempt_at
// уходит в будущее (backoff), last_error обрезается до 1000 символов.
func TestMarkFailedBackoffAndTruncation(t *testing.T) {
	pool := newTestPool(t)
	store := NewStore(pool)
	ctx := context.Background()

	id := insertMessage(t, pool, randomID("obx-"), randomID("order-"), 1, attempts(2))
	claimed, err := store.Claim(ctx, "relay-test-5", claimLimit, time.Minute)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	found := false
	for _, m := range claimed {
		if m.ID == id.ID {
			found = true
			if m.Attempts != 2 {
				t.Fatalf("claimed attempts = %d, want 2", m.Attempts)
			}
		}
	}
	if !found {
		t.Fatalf("message %s not claimed", id.ID)
	}

	reason := strings.Repeat("kafka broker not available: ", 60)
	next := time.Now().UTC().Add(30 * time.Second)
	if err := store.MarkFailed(ctx, "relay-test-5", id.ID, reason, next); err != nil {
		t.Fatalf("MarkFailed: %v", err)
	}

	var attemptsCount int
	var lastError string
	var nextAttempt time.Time
	err = pool.QueryRow(ctx, `
        SELECT attempts, last_error, next_attempt_at
        FROM outbox_messages WHERE id = $1
    `, id.ID).Scan(&attemptsCount, &lastError, &nextAttempt)
	if err != nil {
		t.Fatalf("read message: %v", err)
	}
	if attemptsCount != 3 {
		t.Fatalf("attempts = %d, want 3", attemptsCount)
	}
	if len(lastError) != 1000 {
		t.Fatalf("last_error length = %d, want 1000", len(lastError))
	}
	if nextAttempt.Before(time.Now().UTC().Add(20 * time.Second)) {
		t.Fatalf("next_attempt_at = %v, want ~%v", nextAttempt, next)
	}
	var lockedBy *string
	if err := pool.QueryRow(ctx,
		`SELECT locked_by FROM outbox_messages WHERE id = $1`, id.ID).Scan(&lockedBy); err != nil {
		t.Fatalf("read locked_by: %v", err)
	}
	if lockedBy != nil {
		t.Fatalf("lease not released after MarkFailed: %v", lockedBy)
	}
}

// TestMarkFailedRespectsLeaseOwner: чужой MarkFailed не перезаписывает
// чужую аренду — релей получает ошибку lease lost, attempts не растёт.
func TestMarkFailedRespectsLeaseOwner(t *testing.T) {
	pool := newTestPool(t)
	store := NewStore(pool)
	ctx := context.Background()

	id := insertMessage(t, pool, randomID("obx-"), randomID("order-"), 1)
	if _, err := store.Claim(ctx, "relay-owner", claimLimit, time.Minute); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	err := store.MarkFailed(ctx, "relay-imposter", id.ID, "boom", time.Now().UTC())
	if err == nil {
		t.Fatal("imposter MarkFailed must report lease lost")
	}
	if !strings.Contains(err.Error(), "lease lost") {
		t.Fatalf("expected lease lost error, got %v", err)
	}
	var attemptsCount int
	if err := pool.QueryRow(ctx,
		`SELECT attempts FROM outbox_messages WHERE id = $1`, id.ID).Scan(&attemptsCount); err != nil {
		t.Fatalf("read attempts: %v", err)
	}
	if attemptsCount != 0 {
		t.Fatalf("imposter MarkFailed changed attempts to %d, want 0", attemptsCount)
	}
	var lockedBy *string
	if err := pool.QueryRow(ctx,
		`SELECT locked_by FROM outbox_messages WHERE id = $1`, id.ID).Scan(&lockedBy); err != nil {
		t.Fatalf("read locked_by: %v", err)
	}
	if lockedBy == nil || *lockedBy != "relay-owner" {
		t.Fatalf("owner lease must stay intact, got %v", lockedBy)
	}
}

// TestReleaseFreesOwnerLeases: при штатном завершении релей снимает
// свои активные аренды; чужие записи не затрагиваются.
func TestReleaseFreesOwnerLeases(t *testing.T) {
	pool := newTestPool(t)
	store := NewStore(pool)
	ctx := context.Background()

	own := insertMessage(t, pool, randomID("obx-"), randomID("order-"), 1)
	foreign := insertMessage(t, pool, randomID("obx-"), randomID("order-"), 1, locked("relay-other", time.Hour))

	if _, err := store.Claim(ctx, "relay-shutdown", claimLimit, time.Minute); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	released, err := store.Release(ctx, "relay-shutdown")
	if err != nil {
		t.Fatalf("Release: %v", err)
	}
	if released < 1 {
		t.Fatalf("released = %d, want at least the claimed message", released)
	}

	var ownLockedBy *string
	if err := pool.QueryRow(ctx,
		`SELECT locked_by FROM outbox_messages WHERE id = $1`, own.ID).Scan(&ownLockedBy); err != nil {
		t.Fatalf("read own locked_by: %v", err)
	}
	if ownLockedBy != nil {
		t.Fatalf("own lease not released: %v", *ownLockedBy)
	}
	var foreignLockedBy *string
	if err := pool.QueryRow(ctx,
		`SELECT locked_by FROM outbox_messages WHERE id = $1`, foreign.ID).Scan(&foreignLockedBy); err != nil {
		t.Fatalf("read foreign locked_by: %v", err)
	}
	if foreignLockedBy == nil || *foreignLockedBy != "relay-other" {
		t.Fatalf("foreign lease must stay intact, got %v", foreignLockedBy)
	}
}

// TestClaimSkipsNotYetDue: сообщение с next_attempt_at в будущем
// (backoff после неудачи) не захватывается до срока.
func TestClaimSkipsNotYetDue(t *testing.T) {
	pool := newTestPool(t)
	store := NewStore(pool)
	ctx := context.Background()

	id := insertMessage(t, pool, randomID("obx-"), randomID("order-"), 1, nextAttempt(time.Hour))

	claimed, err := store.Claim(ctx, "relay-test-6", claimLimit, time.Minute)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	for _, m := range claimed {
		if m.ID == id.ID {
			t.Fatalf("message %s claimed before next_attempt_at", id.ID)
		}
	}
}
