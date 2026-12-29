package queryhttp

import (
	"context"
	"net/http/httptest"
	"testing"

	"example.com/orderflow/internal/query"
)

type stub struct{}

func (stub) Get(context.Context, string, int64) (query.Summary, error) {
	return query.Summary{}, &query.NotReady{Current: 1, Required: 2}
}
func (stub) List(context.Context, string, int) (query.Page, error) {
	return query.Page{Items: []query.Summary{}}, nil
}

func TestHTTP(t *testing.T) {
	for _, tt := range []struct {
		path   string
		status int
	}{
		{"/v1/orders/id?min_version=2", 409}, {"/v1/orders/id?min_version=0", 400},
		{"/v1/orders/id?min_version=-1", 400}, {"/v1/orders/id?min_version=", 400},
		{"/v1/orders/id?min_version=1&min_version=2", 400}, {"/v1/orders/id?min_version=999999999999999999999", 400},
		{"/v1/orders?min_version=1", 400}, {"/v1/orders?limit=2", 200},
	} {
		t.Run(tt.path, func(t *testing.T) {
			w := httptest.NewRecorder()
			Handler(stub{}).ServeHTTP(w, httptest.NewRequest("GET", tt.path, nil))
			if w.Code != tt.status {
				t.Fatalf("%d %s", w.Code, w.Body.String())
			}
			if tt.status == 409 && w.Header().Get("Retry-After") != "1" {
				t.Fatal("missing retry hint")
			}
			if tt.status == 409 && w.Header().Get("Cache-Control") != "no-store" {
				t.Fatal("missing no-store cache directive")
			}
		})
	}
}
