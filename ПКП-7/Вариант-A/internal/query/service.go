package query

import (
	"context"
	"errors"
)

var ErrNotFound = errors.New("order view not found")
var ErrInvalid = errors.New("invalid query")

// Summary is owned by the read service; it is not the command aggregate.
type Summary struct {
	ID         string `json:"id"`
	Version    int64  `json:"version"`
	Status     string `json:"status"`
	TotalCents int64  `json:"total_cents"`
	ItemCount  int64  `json:"item_count"`
}

type Page struct {
	Items []Summary `json:"items"`
	Next  string    `json:"next_cursor,omitempty"`
}

type Reader interface {
	Find(context.Context, string) (Summary, error)
	List(context.Context, string, int) (Page, error)
}

type NotReady struct{ Current, Required int64 }

func (e *NotReady) Error() string { return "projection_not_ready" }

type Service struct{ Reader Reader }

func (s Service) Get(ctx context.Context, id string, min int64) (Summary, error) {
	if id == "" || len(id) > 80 || min < 0 {
		return Summary{}, ErrInvalid
	}
	v, err := s.Reader.Find(ctx, id)
	if errors.Is(err, ErrNotFound) && min > 0 {
		return Summary{}, &NotReady{Required: min}
	}
	if err != nil {
		return Summary{}, err
	}
	if v.Version < min {
		return Summary{}, &NotReady{Current: v.Version, Required: min}
	}
	return v, nil
}

func (s Service) List(ctx context.Context, cursor string, limit int) (Page, error) {
	if len(cursor) > 80 || limit < 1 || limit > 100 {
		return Page{}, ErrInvalid
	}
	return s.Reader.List(ctx, cursor, limit)
}
