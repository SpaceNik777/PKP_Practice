package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"example.com/orderflow/internal/lifecycle"
	"example.com/orderflow/internal/projection"
	"example.com/orderflow/internal/query"
	"example.com/orderflow/internal/queryhttp"
	"example.com/orderflow/internal/querypg"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		slog.Error("order-query stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	db, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		return err
	}
	defer db.Close()
	projectDB, err := pgxpool.New(ctx, os.Getenv("PROJECTOR_DATABASE_URL"))
	if err != nil {
		return err
	}
	defer projectDB.Close()
	kafkaCtx, cancelKafka := context.WithCancel(context.Background())
	defer cancelKafka()
	client, err := kgo.NewClient(
		kgo.WithContext(kafkaCtx),
		kgo.SeedBrokers(os.Getenv("KAFKA_BROKER")),
		kgo.ConsumeTopics("order.events.v1"),
		kgo.ConsumerGroup("order-query-v1"),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		return err
	}
	defer func() {
		client.AllowRebalance()
		leaveCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := client.LeaveGroupContext(leaveCtx); err != nil {
			slog.Warn("group departure not acknowledged; session will expire", "error", err)
		}
		// Прерываем также внутренние запросы клиента, если брокер недоступен.
		cancelKafka()
		client.Close()
	}()
	service := query.Service{Reader: querypg.Store{DB: db}}
	projector := projection.Projector{DB: projectDB, Client: client}
	return lifecycle.Serve(ctx, queryhttp.Handler(service), projector.Run)
}
