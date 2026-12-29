package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"example.com/orderflow/internal/messaging"
	"example.com/orderflow/internal/order"
	"example.com/orderflow/internal/platform/inbox"
)

// applierStub подменяет атомарный обработчик: unit-тесты process
// выполняются без БД и Kafka.
type applierStub struct {
	calls int
	last  order.CommandRecord
	err   error
}

func (a *applierStub) Handle(_ context.Context, record order.CommandRecord) error {
	a.calls++
	a.last = record
	return a.err
}

// envelope строит валидный конверт order.create; mutate правит поля до
// сериализации (например, ломает version или command_id).
func envelope(t *testing.T, mutate func(*messaging.Command)) []byte {
	t.Helper()
	payload, err := json.Marshal(messaging.CreateOrderPayload{
		Lines: []messaging.Line{{SKU: "ITEM-001", Quantity: 1, UnitCents: 12900}},
	})
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	command := messaging.Command{
		CommandID: "cmd-1", CommandType: messaging.CreateOrderCommand, CommandVersion: 1,
		AggregateID: "order-demo-1", RequestedAt: time.Now().UTC(),
		CorrelationID: "checkout:order-demo-1", Payload: payload,
	}
	if mutate != nil {
		mutate(&command)
	}
	value, err := json.Marshal(command)
	if err != nil {
		t.Fatalf("marshal command: %v", err)
	}
	return value
}

func record(value []byte) *kgo.Record {
	return &kgo.Record{Topic: topic, Partition: 0, Offset: 7, Value: value}
}

// TestProcessSkipsBrokenEnvelopeWithoutStoppingPartition: битый конверт
// — poison (skip+алерт), воркер фиксирует offset и продолжает партицию;
// обработчик не вызывается, стопа нет.
func TestProcessSkipsBrokenEnvelopeWithoutStoppingPartition(t *testing.T) {
	applier := &applierStub{}
	err := process(context.Background(), applier, record([]byte("{not json")))
	if err == nil {
		t.Fatal("broken envelope must return an error for the alert log")
	}
	if !isPoison(err) {
		t.Fatalf("broken envelope must be classified as poison (skip+alert), got %v", err)
	}
	if applier.calls != 0 {
		t.Fatalf("handler called %d times for broken envelope, want 0", applier.calls)
	}
	if !errors.Is(err, messaging.ErrInvalidCommand) {
		t.Fatalf("error must wrap messaging.ErrInvalidCommand, got %v", err)
	}
}

// TestProcessSkipsEnvelopeValidationFailure: конверт, не проходящий
// валидацию (command_version ≠ 1), — poison без вызова обработчика.
func TestProcessSkipsEnvelopeValidationFailure(t *testing.T) {
	applier := &applierStub{}
	value := envelope(t, func(c *messaging.Command) { c.CommandVersion = 2 })
	err := process(context.Background(), applier, record(value))
	if !isPoison(err) {
		t.Fatalf("validation failure must be poison, got %v", err)
	}
	if applier.calls != 0 {
		t.Fatalf("handler called %d times, want 0", applier.calls)
	}
}

// TestProcessSkipsMessageIDReused: повторное использование command_id
// с другим payload — poison (skip+алерт), а не стоп партиции.
func TestProcessSkipsMessageIDReused(t *testing.T) {
	applier := &applierStub{err: inbox.ErrMessageIDReused}
	value := envelope(t, nil)
	err := process(context.Background(), applier, record(value))
	if !isPoison(err) {
		t.Fatalf("ErrMessageIDReused must be poison, got %v", err)
	}
	if applier.calls != 1 {
		t.Fatalf("handler calls = %d, want 1", applier.calls)
	}
}

// TestProcessSkipsMalformedPayload: нечитаемый payload внутри валидного
// конверта — poison (skip+алерт).
func TestProcessSkipsMalformedPayload(t *testing.T) {
	applier := &applierStub{err: fmt.Errorf("handle: %w", order.ErrMalformedPayload)}
	value := envelope(t, nil)
	err := process(context.Background(), applier, record(value))
	if !isPoison(err) {
		t.Fatalf("ErrMalformedPayload must be poison, got %v", err)
	}
}

// TestProcessStopsPartitionOnTransientError: штатный сбой обработки
// (например, недоступность БД) — НЕ poison: воркер останавливается
// без фиксации offset, брокер доставит запись повторно.
func TestProcessStopsPartitionOnTransientError(t *testing.T) {
	applier := &applierStub{err: errors.New("postgres down")}
	value := envelope(t, nil)
	err := process(context.Background(), applier, record(value))
	if err == nil || isPoison(err) {
		t.Fatalf("transient failure must stop the worker (not poison), got %v", err)
	}
	if applier.calls != 1 {
		t.Fatalf("handler calls = %d, want 1", applier.calls)
	}
}

// TestProcessPassesValidatedCommandToHandler: валидный конверт доходит
// до обработчика декодированным, Raw сохраняется для аудита.
func TestProcessPassesValidatedCommandToHandler(t *testing.T) {
	applier := &applierStub{}
	value := envelope(t, nil)
	if err := process(context.Background(), applier, record(value)); err != nil {
		t.Fatalf("process valid command: %v", err)
	}
	if applier.calls != 1 {
		t.Fatalf("handler calls = %d, want 1", applier.calls)
	}
	got := applier.last
	if got.Command.CommandID != "cmd-1" || got.Command.AggregateID != "order-demo-1" {
		t.Fatalf("decoded command: %+v", got.Command)
	}
	if string(got.Raw) != string(value) {
		t.Fatal("raw envelope not preserved")
	}
	if got.Topic != topic || got.Partition != 0 || got.Offset != 7 {
		t.Fatalf("transport position: %+v", got)
	}
}
