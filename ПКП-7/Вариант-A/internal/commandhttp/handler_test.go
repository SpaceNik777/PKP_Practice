package commandhttp

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"testing"

	"example.com/orderflow/internal/command"
	"example.com/orderflow/internal/order"
)

func TestRespond(t *testing.T) {
	for _, tt := range []struct {
		name   string
		err    error
		status int
		code   string
	}{
		{"success", nil, 201, ""},
		{"invalid", order.ErrInvalid, 400, "invalid_command"},
		{"conflict", order.ErrConflict, 409, "command_conflict"},
		{"missing", order.ErrNotFound, 404, "order_not_found"},
		{"wrapped", fmt.Errorf("cancel: %w", order.ErrConflict), 409, "command_conflict"},
		{"storage", errors.New("private database error"), 503, "unavailable"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			receipt := command.Receipt{ID: "order-1", Version: 1, Status: "PENDING"}
			respond(w, 201, receipt, tt.err)
			if w.Code != tt.status {
				t.Fatalf("status = %d, want %d", w.Code, tt.status)
			}
			if tt.err == nil {
				var got command.Receipt
				if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || got != receipt {
					t.Fatalf("receipt = %+v, error = %v", got, err)
				}
				return
			}
			var got map[string]string
			if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			if len(got) != 1 || got["code"] != tt.code {
				t.Fatalf("error response = %v, want code %q", got, tt.code)
			}
		})
	}
}
