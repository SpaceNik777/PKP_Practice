// Consumer команд order.commands.v1 с атомарным обработчиком на БД.
//
// Порядок операций строго фиксирован: process (транзакция БД: inbox +
// заказ + outbox) → затем CommitRecords (фиксация offset в Kafka).
// Если между ними процесс аварийно завершится, брокер доставит команду
// повторно, но command_inbox безопасно отсечёт дубликат — ровно один
// бизнес-эффект на команду создания заказа.
//
// Poison-классы (регламент docs/delivery-policy.md §3.3) обрабатываются
// как skip+алерт, а не как остановка воркера: конверт, не прошедший
// валидацию до Handle, повторное использование command_id с другим
// payload (ErrMessageIDReused) и нечитаемый payload внутри валидного
// конверта не исправятся ретраями. Воркер пишет alert-лог, фиксирует
// offset poison-записи и продолжает партицию; log.Fatal для этих
// классов запрещён.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"example.com/orderflow/internal/messaging"
	"example.com/orderflow/internal/order"
	"example.com/orderflow/internal/platform/inbox"
)

const topic = "order.commands.v1"

// commandApplier — атомарный обработчик команды. Интерфейс позволяет
// unit-тестам process подставить заглушку без реальной БД.
type commandApplier interface {
	Handle(ctx context.Context, record order.CommandRecord) error
}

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

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return fmt.Errorf("connect postgres: %w", err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		return fmt.Errorf("ping postgres: %w", err)
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers), kgo.ConsumeTopics(topic), kgo.ConsumerGroup("order-command-v1"),
		kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll(), kgo.ClientID("orderflow-order-command-worker"),
	)
	if err != nil {
		return fmt.Errorf("create Kafka consumer: %w", err)
	}
	defer client.Close()

	handler := order.NewCommandHandler(pool)
	for {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			client.AllowRebalance()
			return fmt.Errorf("poll Kafka: %v", errs)
		}
		var processErr error
		fetches.EachRecord(func(record *kgo.Record) {
			if processErr != nil {
				return
			}
			if err := process(ctx, handler, record); err != nil {
				if isPoison(err) {
					// Poison по регламенту: лог + алерт + фиксация offset
					// (skip). Ошибка конкретной записи — не повод останавливать
					// воркер и блокировать партицию, поэтому партиция
					// продолжает обрабатываться.
					log.Printf("ALERT poison command skipped partition=%d offset=%d: %v", record.Partition, record.Offset, err)
					if cerr := client.CommitRecords(ctx, record); cerr != nil {
						processErr = fmt.Errorf("commit poison skip partition=%d offset=%d: %w", record.Partition, record.Offset, cerr)
					} else {
						log.Printf("committed poison skip partition=%d offset=%d", record.Partition, record.Offset)
					}
					return
				}
				processErr = fmt.Errorf("process partition=%d offset=%d: %w", record.Partition, record.Offset, err)
				return
			}
			// Эксперимент A: управляемый краш после коммита транзакции БД
			// и до фиксации offset. Код выхода 17.
			if os.Getenv("CRASH_AFTER_DB_COMMIT") == "1" {
				log.Printf("CRASH_AFTER_DB_COMMIT=1: exit(17) after db commit before CommitRecords partition=%d offset=%d", record.Partition, record.Offset)
				os.Exit(17)
			}
			if err := client.CommitRecords(ctx, record); err != nil {
				processErr = fmt.Errorf("commit partition=%d offset=%d: %w", record.Partition, record.Offset, err)
				return
			}
			log.Printf("committed partition=%d offset=%d", record.Partition, record.Offset)
		})
		client.AllowRebalance()
		if processErr != nil {
			return processErr
		}
	}
}

// process валидирует конверт команды до Handle: повреждённый конверт —
// poison record, его судьба решается транспортными политиками
// (skip+алерт), а не доменным отказом. Остальные ошибки обработки
// (например, недоступность БД) возвращаются как есть: воркер
// останавливается без фиксации offset, и брокер доставит запись
// повторно.
func process(ctx context.Context, applier commandApplier, record *kgo.Record) error {
	command, err := messaging.DecodeCommandType(record.Value, messaging.CreateOrderCommand)
	if err != nil {
		return fmt.Errorf("validate envelope: %w", err)
	}
	return applier.Handle(ctx, order.CommandRecord{
		Topic: record.Topic, Partition: record.Partition, Offset: record.Offset,
		Raw: record.Value, Command: command,
	})
}

// isPoison различает постоянный отказ конкретной записи (skip+алерт) от
// отказа обработки (стоп воркера, повторная доставка без коммита
// offset).
func isPoison(err error) bool {
	return errors.Is(err, messaging.ErrInvalidCommand) ||
		errors.Is(err, inbox.ErrMessageIDReused) ||
		errors.Is(err, order.ErrMalformedPayload)
}

func envOr(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}
