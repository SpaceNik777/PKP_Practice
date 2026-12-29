package order

import (
	"errors"
	"math"
	"strings"
)

var (
	ErrInvalid  = errors.New("invalid order")
	ErrConflict = errors.New("order conflict")
	ErrNotFound = errors.New("order not found")
)

type Line struct {
	SKU       string `json:"sku"`
	Quantity  int64  `json:"quantity"`
	UnitCents int64  `json:"unit_cents"`
}

type Order struct {
	ID         string `json:"id"`
	Version    int64  `json:"version"`
	Status     string `json:"status"`
	Lines      []Line `json:"lines"`
	TotalCents int64  `json:"total_cents"`
}

func ValidID(id string) bool {
	if len(id) == 0 || len(id) > 80 {
		return false
	}
	for _, c := range id {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_') {
			return false
		}
	}
	return true
}

func New(id string, lines []Line) (Order, error) {
	if !ValidID(id) || len(lines) == 0 || len(lines) > 100 {
		return Order{}, ErrInvalid
	}
	var total int64
	seen := make(map[string]bool)
	for _, line := range lines {
		if strings.TrimSpace(line.SKU) == "" || len(line.SKU) > 80 || seen[line.SKU] || line.Quantity <= 0 || line.UnitCents <= 0 {
			return Order{}, ErrInvalid
		}
		seen[line.SKU] = true
		if line.Quantity > math.MaxInt64/line.UnitCents {
			return Order{}, ErrInvalid
		}
		subtotal := line.Quantity * line.UnitCents
		if total > math.MaxInt64-subtotal {
			return Order{}, ErrInvalid
		}
		total += subtotal
	}
	return Order{ID: id, Version: 1, Status: "PENDING", Lines: append([]Line(nil), lines...), TotalCents: total}, nil
}

// Cancel covers a local pending order before reservation/payment are introduced.
func (o Order) Cancel(expected int64) (Order, error) {
	if expected < 1 {
		return Order{}, ErrInvalid
	}
	if o.Version != expected || o.Status != "PENDING" {
		return Order{}, ErrConflict
	}
	o.Version++
	o.Status = "CANCELLED"
	return o, nil
}
