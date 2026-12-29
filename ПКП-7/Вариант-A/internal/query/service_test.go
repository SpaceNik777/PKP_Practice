package query

import (
	"context"
	"errors"
	"testing"
)

type reader struct {
	v    Summary
	err  error
	seen context.Context
}

func (r *reader) Find(ctx context.Context, _ string) (Summary, error) {
	r.seen = ctx
	return r.v, r.err
}
func (r *reader) List(context.Context, string, int) (Page, error) { return Page{}, r.err }

func TestMinimumVersion(t *testing.T) {
	dbErr := errors.New("db unavailable")
	for _, tt := range []struct {
		name         string
		current, min int64
		err          error
		pending      bool
	}{
		{"fresh", 2, 2, nil, false}, {"newer", 3, 2, nil, false}, {"stale", 1, 2, nil, true},
		{"older-than-min", 4, 2, nil, false},
		{"absent-after-write", 0, 1, ErrNotFound, true}, {"absent", 0, 0, ErrNotFound, false}, {"failed-db", 0, 1, dbErr, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := &reader{v: Summary{Version: tt.current}, err: tt.err}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			v, err := (Service{Reader: r}).Get(ctx, "id", tt.min)
			var pending *NotReady
			if errors.As(err, &pending) != tt.pending {
				t.Fatalf("got %v", err)
			}
			if !tt.pending && !errors.Is(err, tt.err) {
				t.Fatalf("got %v want %v", err, tt.err)
			}
			if err == nil && v.Version != tt.current {
				t.Fatalf("version %d, want %d", v.Version, tt.current)
			}
			if r.seen != ctx {
				t.Fatal("context replaced")
			}
		})
	}
}
