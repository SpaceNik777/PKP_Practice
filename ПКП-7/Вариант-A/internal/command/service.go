package command

import (
	"context"

	"example.com/orderflow/internal/order"
)

type Create struct {
	ID    string       `json:"id"`
	Lines []order.Line `json:"lines"`
}

type Cancel struct {
	ID              string `json:"-"`
	ExpectedVersion int64  `json:"expected_version"`
}

type Receipt struct {
	ID      string `json:"id"`
	Version int64  `json:"version"`
	Status  string `json:"status"`
}

// Writer commits the decision, its receipt and the outgoing event atomically.
// The contract belongs to its consumer, not to PostgreSQL.
type Writer interface {
	Create(context.Context, string, Create) (Receipt, error)
	Cancel(context.Context, string, Cancel) (Receipt, error)
}

type Service struct{ Writer Writer }

func (s Service) Create(ctx context.Context, key string, c Create) (Receipt, error) {
	if !order.ValidID(key) {
		return Receipt{}, order.ErrInvalid
	}
	if _, err := order.New(c.ID, c.Lines); err != nil {
		return Receipt{}, err
	}
	return s.Writer.Create(ctx, key, c)
}

func (s Service) Cancel(ctx context.Context, key string, c Cancel) (Receipt, error) {
	if !order.ValidID(key) || !order.ValidID(c.ID) || c.ExpectedVersion < 1 {
		return Receipt{}, order.ErrInvalid
	}
	return s.Writer.Cancel(ctx, key, c)
}
