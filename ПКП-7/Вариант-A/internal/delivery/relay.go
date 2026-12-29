package delivery

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Relay is deliberately serialized in this teaching baseline.
type Relay struct {
	DB     *pgxpool.Pool
	Client *kgo.Client
	Topic  string
}

func (r Relay) Once(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	tx, err := r.DB.Begin(ctx)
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
	var locked bool
	if err = tx.QueryRow(ctx, "SELECT pg_try_advisory_xact_lock(9009)").Scan(&locked); err != nil {
		return err
	}
	if !locked {
		return nil
	}
	var seq int64
	var key string
	var payload []byte
	err = tx.QueryRow(ctx, "SELECT seq,aggregate_id,payload FROM outbox WHERE NOT published ORDER BY seq LIMIT 1").Scan(&seq, &key, &payload)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if err = r.Client.ProduceSync(ctx, &kgo.Record{Topic: r.Topic, Key: []byte(key), Value: payload}).FirstErr(); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, "UPDATE outbox SET published=true WHERE seq=$1", seq); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (r Relay) Run(ctx context.Context) {
	for ctx.Err() == nil {
		if err := r.Once(ctx); err != nil && ctx.Err() == nil {
			slog.Warn("relay retry", "error", err)
		}
		if !pause(ctx, 100*time.Millisecond) {
			return
		}
	}
}

func pause(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
