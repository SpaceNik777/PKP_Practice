// Пакет messaging описывает транспортные конверты обмена сообщениями.
//
// В OrderFlow команда order.create запрашивает создание заказа, а события
// order.created и order.create_rejected фиксируют создание или отказ.
package messaging

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"
)

// Event — конверт доменного события. Атрибуты конверта (event_id,
// агрегат, correlation/causation, traceparent) едут вместе с payload
// и позволяют downstream-консьюмерам дедуплицировать события по event_id
// даже при повторной доставке брокером.
type Event struct {
	EventID          string          `json:"event_id"`
	EventType        string          `json:"event_type"`
	EventVersion     int             `json:"event_version"`
	AggregateID      string          `json:"aggregate_id"`
	AggregateVersion int64           `json:"aggregate_version"`
	OccurredAt       time.Time       `json:"occurred_at"`
	CorrelationID    string          `json:"correlation_id"`
	CausationID      string          `json:"causation_id"`
	Traceparent      string          `json:"traceparent,omitempty"`
	Payload          json.RawMessage `json:"payload"`
}

// NewEventID генерирует идентификатор события из crypto/rand.
//
// Идентификатор создаётся один раз до записи события в outbox и не
// меняется при повторных попытках отправки: иначе downstream-консьюмер
// принял бы повторную отправку за новое событие и обработал бы его дважды.
func NewEventID() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("generate event id: %w", err)
	}
	return hex.EncodeToString(raw[:]), nil
}
