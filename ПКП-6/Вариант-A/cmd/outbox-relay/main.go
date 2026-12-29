// Outbox relay — polling publisher: циклически захватывает пачки
// сообщений из outbox и публикует их в Kafka вне долгих транзакций БД.
//
// События одного заказа OrderFlow публикуются по порядку версий.
// Claim запрещает захват старшей версии агрегата до
// публикации младшей, а ключ сообщения равен aggregate_id.
//
// Гарантия доставки — at-least-once: краш между ProduceSync и
// MarkPublished приводит к повторной публикации того же event_id после
// истечения аренды; дедупликация — обязанность downstream-инбокса.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"example.com/orderflow/internal/platform/outbox"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	dsn := envOr("ORDERFLOW_PG_DSN", "postgres://orderflow:orderflow-local@127.0.0.1:55441/orderflow?sslmode=disable")
	brokers := envOr("ORDERFLOW_KAFKA_BROKERS", "127.0.0.1:19096")
	lease := 15 * time.Second
	if raw := os.Getenv("ORDERFLOW_OUTBOX_LEASE"); raw != "" {
		parsed, err := time.ParseDuration(raw)
		if err != nil {
			return fmt.Errorf("parse ORDERFLOW_OUTBOX_LEASE: %w", err)
		}
		if parsed <= 0 {
			return fmt.Errorf("ORDERFLOW_OUTBOX_LEASE must be positive")
		}
		lease = parsed
	}
	batch := 50
	if raw := os.Getenv("ORDERFLOW_OUTBOX_BATCH"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil {
			return fmt.Errorf("parse ORDERFLOW_OUTBOX_BATCH: %w", err)
		}
		if parsed <= 0 {
			return fmt.Errorf("ORDERFLOW_OUTBOX_BATCH must be positive")
		}
		batch = parsed
	}

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return fmt.Errorf("connect postgres: %w", err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		return fmt.Errorf("ping postgres: %w", err)
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ClientID("orderflow-outbox-relay"),
	)
	if err != nil {
		return fmt.Errorf("create Kafka producer: %w", err)
	}
	defer client.Close()

	store := outbox.NewStore(pool)
	hostname, err := os.Hostname()
	if err != nil {
		return fmt.Errorf("resolve relay owner: %w", err)
	}
	owner := hostname + ":" + strconv.Itoa(os.Getpid())
	log.Printf("outbox relay started owner=%s brokers=%s lease=%s batch=%d", owner, brokers, lease, batch)

	// Штатное завершение: снимаем свои активные аренды, чтобы другой
	// релей подхватил записи сразу, а не после истечения lease. Лучшие
	// усилия: сбой освобождения не меняет результат завершения.
	defer func() {
		if ctx.Err() == nil {
			return
		}
		releaseCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		released, err := store.Release(releaseCtx, owner)
		switch {
		case err != nil:
			log.Printf("release outbox leases on shutdown: %v", err)
		case released > 0:
			log.Printf("released %d outbox lease(s) on shutdown", released)
		}
	}()

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		messages, err := store.Claim(ctx, owner, batch, lease)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			log.Printf("claim outbox: %v", err)
			if !sleep(ctx, time.Second) {
				return ctx.Err()
			}
			continue
		}
		if len(messages) == 0 {
			// Пустая выборка — короткая пауза, чувствительная к отмене
			// корневого контекста.
			if !sleep(ctx, 100*time.Millisecond) {
				return ctx.Err()
			}
			continue
		}
		for _, message := range messages {
			// Ошибка одного сообщения логируется и учитывается счётчиком
			// попыток в БД, но не останавливает процесс и обработку пачки.
			if err := publishOne(ctx, client, store, owner, message); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				log.Printf("%v", err)
			}
		}
	}
}

// publishOne публикует одно сообщение синхронно (ProduceSync) и только
// затем разметит его опубликованным. Между этими шагами релей может
// аварийно завершиться — тогда после истечения аренды сообщение будет
// опубликовано повторно с тем же event_id (at-least-once).
func publishOne(
	ctx context.Context,
	client *kgo.Client,
	store *outbox.Store,
	owner string,
	message outbox.Message,
) error {
	headers := make([]kgo.RecordHeader, 0, len(message.Headers))
	for key, value := range message.Headers {
		headers = append(headers, kgo.RecordHeader{Key: key, Value: []byte(value)})
	}
	result := client.ProduceSync(ctx, &kgo.Record{
		Topic:   message.Topic,
		Key:     []byte(message.Key),
		Value:   message.Payload,
		Headers: headers,
	})
	if err := result.FirstErr(); err != nil {
		// Отмена контекста при штатном завершении — не сбой публикации:
		// попытка не учитывается (attempts не растут), аренда остаётся
		// до освобождения при завершении или до истечения срока, запись
		// будет подхвачена после рестарта.
		if ctx.Err() != nil {
			return fmt.Errorf("publish outbox %s interrupted by shutdown: %w", message.ID, err)
		}
		delay := min(30*time.Second, time.Second<<min(message.Attempts, 5))
		if markErr := store.MarkFailed(ctx, owner, message.ID, err.Error(), time.Now().Add(delay)); markErr != nil {
			// Обе ошибки остаются в журнале: первичная (публикация) и
			// вторичная (учёт попытки, например lease lost после
			// перезахвата аренды другим релеем).
			log.Printf("publish outbox %s: %v; mark failed: %v", message.ID, err, markErr)
			return fmt.Errorf("publish outbox %s: %w", message.ID, err)
		}
		return fmt.Errorf("publish outbox %s: %w", message.ID, err)
	}
	// Эксперимент B: управляемый сбой после подтверждения брокера и до
	// MarkPublished. Код выхода 29, аренда записи остаётся активной.
	if os.Getenv("FAIL_AFTER_PUBLISH") == "1" {
		log.Printf("FAIL_AFTER_PUBLISH=1: exit(29) after ProduceSync before MarkPublished outbox_id=%s topic=%s", message.ID, message.Topic)
		os.Exit(29)
	}
	return store.MarkPublished(ctx, owner, message.ID)
}

func sleep(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func envOr(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}
