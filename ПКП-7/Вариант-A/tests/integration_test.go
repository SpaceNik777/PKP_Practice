//go:build integration

package tests

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"example.com/orderflow/contracts"
	"example.com/orderflow/internal/command"
	"example.com/orderflow/internal/commandpg"
	"example.com/orderflow/internal/order"
	"example.com/orderflow/internal/projection"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestTransactionalContracts(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	wdb, err := pgxpool.New(ctx, os.Getenv("COMMAND_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	defer wdb.Close()
	rdb, err := pgxpool.New(ctx, os.Getenv("QUERY_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	defer rdb.Close()
	if !t.Run("outbox-insert-failure-rolls-back-cancel", func(t *testing.T) {
		id := "rollback-" + uuid.NewString()
		key := "cancel-" + uuid.NewString()
		svc := command.Service{Writer: commandpg.Store{DB: wdb}}
		c := command.Create{ID: id, Lines: []order.Line{{SKU: "GO", Quantity: 1, UnitCents: 2500}}}
		if _, err := svc.Create(ctx, uuid.NewString(), c); err != nil {
			t.Fatal(err)
		}

		// Only the fault-injection connection sees the temporary outbox.
		cfg := wdb.Config()
		cfg.MinConns, cfg.MaxConns = 0, 1
		faultDB, err := pgxpool.NewWithConfig(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer faultDB.Close()
		if _, err = faultDB.Exec(ctx, `CREATE TEMP TABLE outbox (
			LIKE public.outbox INCLUDING DEFAULTS,
			CONSTRAINT injected_outbox_failure CHECK (false)
		)`); err != nil {
			t.Fatal(err)
		}
		cmd := command.Cancel{ID: id, ExpectedVersion: 1}
		faultSvc := command.Service{Writer: commandpg.Store{DB: faultDB}}
		failedReceipt, err := faultSvc.Cancel(ctx, key, cmd)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "23514" || pgErr.ConstraintName != "injected_outbox_failure" {
			t.Fatalf("expected injected Outbox check violation, got %v", err)
		}
		if failedReceipt != (command.Receipt{}) {
			t.Fatalf("failed command returned a receipt: %+v", failedReceipt)
		}

		var version int64
		var status string
		var events, receipts int
		err = wdb.QueryRow(ctx, `SELECT (body->>'version')::bigint, body->>'status',
			(SELECT count(*) FROM outbox WHERE aggregate_id=$1),
			(SELECT count(*) FROM receipts WHERE key=$2)
			FROM orders WHERE id=$1`, id, key).Scan(&version, &status, &events, &receipts)
		if err != nil || version != 1 || status != "PENDING" || events != 1 || receipts != 0 {
			t.Fatalf("rollback: version=%d status=%s outbox=%d cancel_receipts=%d err=%v", version, status, events, receipts, err)
		}
		receipt, err := svc.Cancel(ctx, key, cmd)
		if err != nil || receipt.ID != id || receipt.Version != 2 || receipt.Status != "CANCELLED" {
			t.Fatalf("retry after removing fault: receipt=%+v err=%v", receipt, err)
		}
		t.Logf("Outbox INSERT failed with SQLSTATE %s: order=%s v%d, outbox=%d, cancel receipts=%d; same-key retry=%s v%d",
			pgErr.Code, status, version, events, receipts, receipt.Status, receipt.Version)
	}) {
		return
	}
	id := "test-" + uuid.NewString()
	key := "key-" + uuid.NewString()
	svc := command.Service{Writer: commandpg.Store{DB: wdb}}
	c := command.Create{ID: id, Lines: []order.Line{{SKU: "GO", Quantity: 2, UnitCents: 2500}}}
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for range 8 {
		wg.Go(func() {
			v, err := svc.Create(ctx, key, c)
			if err == nil && v.Version != 1 {
				err = errors.New("wrong receipt")
			}
			errs <- err
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	var count int
	if err = wdb.QueryRow(ctx, "SELECT count(*) FROM outbox WHERE aggregate_id=$1", id).Scan(&count); err != nil || count != 1 {
		t.Fatalf("duplicate command: count=%d err=%v", count, err)
	}
	results := make(chan error, 2)
	for range 2 {
		wg.Go(func() {
			_, err := svc.Cancel(ctx, uuid.NewString(), command.Cancel{ID: id, ExpectedVersion: 1})
			results <- err
		})
	}
	wg.Wait()
	close(results)
	success, conflict := 0, 0
	for err := range results {
		if err == nil {
			success++
		} else if errors.Is(err, order.ErrConflict) {
			conflict++
		} else {
			t.Fatal(err)
		}
	}
	if success != 1 || conflict != 1 {
		t.Fatalf("concurrent cancellation: success=%d conflict=%d", success, conflict)
	}
	var payloads [][]byte
	rows, err := wdb.Query(ctx, "SELECT payload FROM outbox WHERE aggregate_id=$1 ORDER BY seq", id)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var raw []byte
		if err = rows.Scan(&raw); err != nil {
			t.Fatal(err)
		}
		payloads = append(payloads, raw)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(payloads) != 2 {
		t.Fatalf("want 2 events got %d", len(payloads))
	}
	// Use a separate aggregate ID so the live query service cannot race this test.
	projectionID := "projection-" + uuid.NewString()
	for i, raw := range payloads {
		var e contracts.OrderEvent
		if err = json.Unmarshal(raw, &e); err != nil {
			t.Fatal(err)
		}
		e.AggregateID = projectionID
		e.EventID = uuid.NewString()
		payloads[i], err = json.Marshal(e)
		if err != nil {
			t.Fatal(err)
		}
	}
	p := projection.Projector{DB: rdb}
	if p.Apply(ctx, []byte(projectionID), payloads[1]) == nil {
		t.Fatal("accepted version gap")
	}
	var e contracts.OrderEvent
	if err = json.Unmarshal(payloads[1], &e); err != nil {
		t.Fatal(err)
	}
	if err = rdb.QueryRow(ctx, "SELECT count(*) FROM inbox WHERE event_id=$1", e.EventID).Scan(&count); err != nil || count != 0 {
		t.Fatalf("failed event acknowledged: %d %v", count, err)
	}
	for _, raw := range [][]byte{payloads[0], payloads[1], payloads[0], payloads[1]} {
		if err = p.Apply(ctx, []byte(projectionID), raw); err != nil {
			t.Fatal(err)
		}
	}
	var version int64
	var status string
	if err = rdb.QueryRow(ctx, "SELECT version,status FROM summaries WHERE id=$1", projectionID).Scan(&version, &status); err != nil || version != 2 || status != "CANCELLED" {
		t.Fatalf("bad projection: %d %s %v", version, status, err)
	}
	e.Payload.TotalCents++
	changed, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	if p.Apply(ctx, []byte(projectionID), changed) == nil {
		t.Fatal("accepted event ID collision")
	}
	if p.Apply(ctx, []byte("wrong-key"), payloads[0]) == nil {
		t.Fatal("accepted wrong partition key")
	}
	if _, err = svc.Create(ctx, key, c); err != nil {
		t.Fatal("historical receipt", err)
	}
	t.Log("8 concurrent repeats, concurrent versions, outbox atomicity, gap rejection, inbox rollback, late duplicates, event collision: passed")
}
