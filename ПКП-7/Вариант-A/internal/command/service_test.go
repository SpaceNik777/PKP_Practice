package command

import (
	"context"
	"errors"
	"testing"

	"example.com/orderflow/internal/order"
)

type writer struct {
	calls int
	ctx   context.Context
}

func (w *writer) Create(ctx context.Context, _ string, c Create) (Receipt, error) {
	w.calls++
	w.ctx = ctx
	return Receipt{ID: c.ID, Version: 1, Status: "PENDING"}, nil
}
func (w *writer) Cancel(ctx context.Context, _ string, c Cancel) (Receipt, error) {
	w.calls++
	w.ctx = ctx
	return Receipt{ID: c.ID, Version: 2, Status: "CANCELLED"}, nil
}

func TestServiceBoundary(t *testing.T) {
	w := &writer{}
	s := Service{Writer: w}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if _, err := s.Create(ctx, "key", Create{ID: "o1"}); !errors.Is(err, order.ErrInvalid) || w.calls != 0 {
		t.Fatalf("invalid command reached writer: %v", err)
	}
	c := Create{ID: "o1", Lines: []order.Line{{SKU: "GO", Quantity: 1, UnitCents: 100}}}
	if _, err := s.Create(ctx, "", c); !errors.Is(err, order.ErrInvalid) || w.calls != 0 {
		t.Fatalf("invalid key reached writer: %v", err)
	}
	if _, err := s.Create(ctx, "key", c); err != nil || w.calls != 1 || w.ctx != ctx {
		t.Fatalf("create context/dispatch: %v", err)
	}
	if _, err := s.Cancel(ctx, "key2", Cancel{ID: "o1", ExpectedVersion: 0}); !errors.Is(err, order.ErrInvalid) || w.calls != 1 {
		t.Fatalf("invalid version reached writer: %v", err)
	}
	if _, err := s.Cancel(ctx, "key2", Cancel{ID: "o1", ExpectedVersion: 1}); err != nil || w.calls != 2 || w.ctx != ctx {
		t.Fatalf("cancel context/dispatch: %v", err)
	}
}
