package projection

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"example.com/orderflow/contracts"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
)

type Projector struct {
	DB     *pgxpool.Pool
	Client *kgo.Client
}

func Validate(e contracts.OrderEvent) error {
	if _, err := uuid.Parse(e.EventID); err != nil {
		return err
	}
	if e.EventVersion != 1 || e.AggregateID == "" || len(e.AggregateID) > 80 || e.OccurredAt.IsZero() || e.CausationID == "" || e.CorrelationID == "" || e.Payload.TotalCents <= 0 || e.Payload.ItemCount <= 0 {
		return errors.New("invalid event envelope")
	}
	switch e.EventType {
	case "order.created":
		if e.AggregateVersion != 1 || e.Payload.Status != "PENDING" {
			return errors.New("invalid creation")
		}
	case "order.cancelled":
		if e.AggregateVersion != 2 || e.Payload.Status != "CANCELLED" {
			return errors.New("invalid cancellation")
		}
	default:
		return errors.New("unsupported event type")
	}
	return nil
}

func (p Projector) Apply(ctx context.Context, key, raw []byte) error {
	var e contracts.OrderEvent
	if err := json.Unmarshal(raw, &e); err != nil {
		return err
	}
	if err := Validate(e); err != nil {
		return err
	}
	if string(key) != e.AggregateID {
		return errors.New("event key mismatch")
	}
	hash := sha256.Sum256(raw)
	tx, err := p.DB.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() {
		rollbackCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := tx.Rollback(rollbackCtx); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
			slog.Warn("rollback failed", "error", err)
		}
	}()
	if _, err = tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1,0))", e.AggregateID); err != nil {
		return err
	}
	var old []byte
	err = tx.QueryRow(ctx, "SELECT payload_hash FROM inbox WHERE event_id=$1", e.EventID).Scan(&old)
	if err == nil {
		if string(old) != string(hash[:]) {
			return errors.New("event ID reused with changed payload")
		}
		return nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	var current int64
	err = tx.QueryRow(ctx, "SELECT version FROM summaries WHERE id=$1", e.AggregateID).Scan(&current)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	// Distinct events for one already applied version are a producer contract violation.
	if e.AggregateVersion != current+1 {
		return fmt.Errorf("version gap/conflict: have %d, received %d", current, e.AggregateVersion)
	}
	_, err = tx.Exec(ctx, `INSERT INTO summaries(id,version,status,total_cents,item_count) VALUES($1,$2,$3,$4,$5)
	 ON CONFLICT(id) DO UPDATE SET version=EXCLUDED.version,status=EXCLUDED.status,total_cents=EXCLUDED.total_cents,item_count=EXCLUDED.item_count`, e.AggregateID, e.AggregateVersion, e.Payload.Status, e.Payload.TotalCents, e.Payload.ItemCount)
	if err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, "INSERT INTO inbox(event_id,payload_hash) VALUES($1,$2)", e.EventID, hash[:]); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (p Projector) Run(ctx context.Context) {
	defer p.Client.AllowRebalance()
	for ctx.Err() == nil {
		fetches := p.Client.PollRecords(ctx, 20)
		if ctx.Err() != nil {
			return
		}
		for _, err := range fetches.Errors() {
			slog.Warn("fetch retry", "error", err.Err)
		}
		for _, rec := range fetches.Records() {
			for ctx.Err() == nil {
				attempt, cancel := context.WithTimeout(ctx, 2*time.Second)
				err := p.Apply(attempt, rec.Key, rec.Value)
				cancel()
				if err == nil {
					commitCtx, stop := context.WithTimeout(ctx, 2*time.Second)
					err = p.Client.CommitRecords(commitCtx, rec)
					stop()
				}
				if err == nil {
					break
				}
				slog.Warn("projection blocked; record not skipped", "partition", rec.Partition, "offset", rec.Offset, "error", err)
				if !pause(ctx, time.Second) {
					return
				}
			}
		}
		p.Client.AllowRebalance()
		if len(fetches.Errors()) > 0 {
			pause(ctx, time.Second)
		}
	}
}

func pause(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
