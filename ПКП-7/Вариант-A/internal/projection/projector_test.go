package projection

import (
	"testing"
	"time"

	"example.com/orderflow/contracts"
	"github.com/google/uuid"
)

func TestContract(t *testing.T) {
	e := contracts.OrderEvent{EventID: uuid.NewString(), EventType: "order.created", EventVersion: 1, AggregateID: "o1", AggregateVersion: 1, OccurredAt: time.Now(), CorrelationID: "o1", CausationID: "c1", Payload: contracts.OrderState{Status: "PENDING", TotalCents: 100, ItemCount: 1}}
	if err := Validate(e); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*contracts.OrderEvent){func(e *contracts.OrderEvent) { e.EventVersion = 2 }, func(e *contracts.OrderEvent) { e.EventType = "order.confirmed" }, func(e *contracts.OrderEvent) { e.AggregateVersion = 2 }, func(e *contracts.OrderEvent) { e.Payload.Status = "CONFIRMED" }} {
		bad := e
		change(&bad)
		if Validate(bad) == nil {
			t.Fatalf("accepted %+v", bad)
		}
	}
}
