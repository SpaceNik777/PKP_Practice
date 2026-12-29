package commandhttp

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"example.com/orderflow/internal/command"
	"example.com/orderflow/internal/httpkit"
	"example.com/orderflow/internal/order"
)

type Actions interface {
	Create(context.Context, string, command.Create) (command.Receipt, error)
	Cancel(context.Context, string, command.Cancel) (command.Receipt, error)
}

func Handler(actions Actions) http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("POST /v1/orders", func(w http.ResponseWriter, r *http.Request) {
		var c command.Create
		if httpkit.Decode(w, r, &c) != nil {
			httpkit.JSON(w, 400, map[string]string{"code": "invalid_json"})
			return
		}
		v, err := actions.Create(r.Context(), r.Header.Get("Idempotency-Key"), c)
		respond(w, 201, v, err)
	})
	m.HandleFunc("POST /v1/orders/{id}/cancel", func(w http.ResponseWriter, r *http.Request) {
		var c command.Cancel
		if httpkit.Decode(w, r, &c) != nil {
			httpkit.JSON(w, 400, map[string]string{"code": "invalid_json"})
			return
		}
		c.ID = r.PathValue("id")
		v, err := actions.Cancel(r.Context(), r.Header.Get("Idempotency-Key"), c)
		respond(w, 200, v, err)
	})
	return httpkit.Bound(m)
}

func respond(w http.ResponseWriter, status int, v command.Receipt, err error) {
	if err == nil {
		httpkit.JSON(w, status, v)
		return
	}
	code := "unavailable"
	status = 503
	switch {
	case errors.Is(err, order.ErrInvalid):
		status = 400
		code = "invalid_command"
	case errors.Is(err, order.ErrConflict):
		status = 409
		code = "command_conflict"
	case errors.Is(err, order.ErrNotFound):
		status = 404
		code = "order_not_found"
	default:
		slog.Error("command failed", "error", err)
	}
	httpkit.JSON(w, status, map[string]string{"code": code})
}
