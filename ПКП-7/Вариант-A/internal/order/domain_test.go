package order

import (
	"errors"
	"math"
	"testing"
)

func TestOrder(t *testing.T) {
	lines := []Line{{SKU: "GO", Quantity: 2, UnitCents: 2500}}
	o, err := New("ord-1", lines)
	if err != nil || o.TotalCents != 5000 || o.Status != "PENDING" || o.Version != 1 {
		t.Fatalf("create: %+v %v", o, err)
	}
	lines[0].Quantity = 99
	if o.Lines[0].Quantity != 2 {
		t.Fatal("aliased caller slice")
	}
	if _, err = o.Cancel(2); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	cancelled, err := o.Cancel(1)
	if err != nil || cancelled.Status != "CANCELLED" || cancelled.Version != 2 {
		t.Fatalf("cancel: %+v %v", cancelled, err)
	}
	if _, err = cancelled.Cancel(2); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
}

func TestInvalidOrders(t *testing.T) {
	for _, lines := range [][]Line{nil, {{SKU: "", Quantity: 1, UnitCents: 1}}, {{SKU: "a", Quantity: 0, UnitCents: 1}}, {{SKU: "a", Quantity: 2, UnitCents: math.MaxInt64}}, {{SKU: "a", Quantity: 1, UnitCents: math.MaxInt64}, {SKU: "b", Quantity: 1, UnitCents: 1}}, {{SKU: "a", Quantity: 1, UnitCents: 1}, {SKU: "a", Quantity: 2, UnitCents: 1}}} {
		if _, err := New("id", lines); !errors.Is(err, ErrInvalid) {
			t.Fatalf("accepted %+v", lines)
		}
	}
}
