package queryhttp

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strconv"

	"example.com/orderflow/internal/httpkit"
	"example.com/orderflow/internal/query"
)

type Queries interface {
	Get(context.Context, string, int64) (query.Summary, error)
	List(context.Context, string, int) (query.Page, error)
}

func Handler(q Queries) http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("GET /v1/orders/{id}", func(w http.ResponseWriter, r *http.Request) {
		var min int64
		if values, ok := r.URL.Query()["min_version"]; ok {
			var err error
			if len(values) != 1 {
				respond(w, nil, query.ErrInvalid)
				return
			}
			min, err = strconv.ParseInt(values[0], 10, 64)
			if err != nil || min < 1 {
				respond(w, nil, query.ErrInvalid)
				return
			}
		}
		v, err := q.Get(r.Context(), r.PathValue("id"), min)
		respond(w, v, err)
	})
	m.HandleFunc("GET /v1/orders", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Has("min_version") {
			respond(w, nil, query.ErrInvalid)
			return
		}
		limit := 20
		if values, ok := r.URL.Query()["limit"]; ok {
			var err error
			if len(values) != 1 {
				respond(w, nil, query.ErrInvalid)
				return
			}
			limit, err = strconv.Atoi(values[0])
			if err != nil {
				respond(w, nil, query.ErrInvalid)
				return
			}
		}
		v, err := q.List(r.Context(), r.URL.Query().Get("cursor"), limit)
		respond(w, v, err)
	})
	return httpkit.Bound(m)
}

func respond(w http.ResponseWriter, v any, err error) {
	if err == nil {
		httpkit.JSON(w, 200, v)
		return
	}
	var pending *query.NotReady
	if errors.As(err, &pending) {
		w.Header().Set("Retry-After", "1")
		w.Header().Set("Cache-Control", "no-store")
		httpkit.JSON(w, 409, map[string]any{"code": "projection_not_ready", "current_version": pending.Current, "required_version": pending.Required})
		return
	}
	status, code := 503, "unavailable"
	if errors.Is(err, query.ErrNotFound) {
		status, code = 404, "order_not_found"
	}
	if errors.Is(err, query.ErrInvalid) {
		status, code = 400, "invalid_query"
	}
	if status == 503 {
		slog.Error("query failed", "error", err)
	}
	httpkit.JSON(w, status, map[string]string{"code": code})
}
