package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"example.com/orderflow/internal/command"
	"example.com/orderflow/internal/commandhttp"
	"example.com/orderflow/internal/commandpg"
	"example.com/orderflow/internal/delivery"
	"example.com/orderflow/internal/lifecycle"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		slog.Error("order-command stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	db, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		return err
	}
	defer db.Close()
	client, err := kgo.NewClient(
		kgo.WithContext(ctx),
		kgo.SeedBrokers(os.Getenv("KAFKA_BROKER")),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProduceRequestTimeout(time.Second),
		kgo.RequestTimeoutOverhead(time.Second),
		kgo.DialTimeout(time.Second),
		kgo.RecordDeliveryTimeout(2*time.Second),
		kgo.MaxBufferedRecords(64),
	)
	if err != nil {
		return err
	}
	defer client.Close()
	service := command.Service{Writer: commandpg.Store{DB: db}}
	relay := delivery.Relay{DB: db, Client: client, Topic: "order.events.v1"}
	return lifecycle.Serve(ctx, commandhttp.Handler(service), relay.Run)
}
