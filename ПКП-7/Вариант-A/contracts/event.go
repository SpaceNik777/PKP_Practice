// Package contracts contains versioned wire data, never service domain models.
package contracts

import "time"

type OrderEvent struct {
	EventID          string     `json:"event_id"`
	EventType        string     `json:"event_type"`
	EventVersion     int        `json:"event_version"`
	AggregateID      string     `json:"aggregate_id"`
	AggregateVersion int64      `json:"aggregate_version"`
	OccurredAt       time.Time  `json:"occurred_at"`
	CorrelationID    string     `json:"correlation_id"`
	CausationID      string     `json:"causation_id"`
	Payload          OrderState `json:"payload"`
}

// Explicit integration representation, not a serialized Order aggregate.
type OrderState struct {
	Status     string `json:"status"`
	TotalCents int64  `json:"total_cents"`
	ItemCount  int64  `json:"item_count"`
}
