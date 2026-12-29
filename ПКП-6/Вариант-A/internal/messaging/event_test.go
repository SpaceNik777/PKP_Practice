package messaging

import (
	"encoding/json"
	"testing"
)

// TestNewEventIDUnique проверяет, что каждый вызов даёт новый
// идентификатор: ретрай релея обязан ехать с тем же event_id, который
// сгенерирован один раз до записи в outbox, а не генерироваться заново.
func TestNewEventIDUnique(t *testing.T) {
	seen := make(map[string]struct{})
	for i := 0; i < 100; i++ {
		id, err := NewEventID()
		if err != nil {
			t.Fatalf("NewEventID: %v", err)
		}
		if len(id) != 32 {
			t.Fatalf("event id length = %d, want 32 hex chars", len(id))
		}
		if _, duplicate := seen[id]; duplicate {
			t.Fatalf("duplicate event id %s", id)
		}
		seen[id] = struct{}{}
	}
}

// TestEventEnvelopeRoundTrip фиксирует контракт конверта события:
// имена полей JSON, по которым downstream-консьюмер дедуплицирует
// события заказов, не должны меняться незаметно.
func TestEventEnvelopeRoundTrip(t *testing.T) {
	payload := json.RawMessage(`{"total_cents":12900}`)
	event := Event{
		EventID: "0af13be93e2f4b1e", EventType: "order.created", EventVersion: 1,
		AggregateID: "order-77", AggregateVersion: 1,
		CorrelationID: "checkout:order-77", CausationID: "cmd-1",
		Traceparent: "00-trace-span-01", Payload: payload,
	}
	data, err := json.Marshal(event)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded Event
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.EventID != event.EventID ||
		decoded.EventType != event.EventType ||
		decoded.AggregateID != event.AggregateID ||
		decoded.AggregateVersion != event.AggregateVersion ||
		decoded.CausationID != event.CausationID {
		t.Fatalf("envelope round trip mismatch: %+v", decoded)
	}
	for _, key := range []string{"event_id", "event_type", "event_version", "aggregate_id", "aggregate_version", "occurred_at", "correlation_id", "causation_id", "payload"} {
		if !contains(string(data), `"`+key+`"`) {
			t.Fatalf("json %s misses field %s", data, key)
		}
	}
}

func contains(haystack, needle string) bool {
	return len(haystack) >= len(needle) && (haystack == needle || indexOf(haystack, needle) >= 0)
}

func indexOf(haystack, needle string) int {
	for i := 0; i+len(needle) <= len(haystack); i++ {
		if haystack[i:i+len(needle)] == needle {
			return i
		}
	}
	return -1
}
