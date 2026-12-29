package commandpg

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	"example.com/orderflow/contracts"
	"example.com/orderflow/internal/command"
	"example.com/orderflow/internal/order"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Store struct{ DB *pgxpool.Pool }

func (s Store) Create(ctx context.Context, key string, c command.Create) (command.Receipt, error) {
	return s.execute(ctx, key, "create", c.ID, c, func(_ context.Context, _ pgx.Tx) (order.Order, error) { return order.New(c.ID, c.Lines) })
}

func (s Store) Cancel(ctx context.Context, key string, c command.Cancel) (command.Receipt, error) {
	return s.execute(ctx, key, "cancel", c.ID, c, func(ctx context.Context, tx pgx.Tx) (order.Order, error) {
		var raw []byte
		if err := tx.QueryRow(ctx, "SELECT body FROM orders WHERE id=$1 FOR UPDATE", c.ID).Scan(&raw); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return order.Order{}, order.ErrNotFound
			}
			return order.Order{}, err
		}
		var o order.Order
		if err := json.Unmarshal(raw, &o); err != nil {
			return order.Order{}, err
		}
		return o.Cancel(c.ExpectedVersion)
	})
}

func (s Store) execute(ctx context.Context, key, action, id string, input any, decide func(context.Context, pgx.Tx) (order.Order, error)) (command.Receipt, error) {
	// Include the route ID: Cancel.ID is intentionally excluded from HTTP JSON.
	raw, err := json.Marshal(struct {
		Action, ID string
		Input      any
	}{action, id, input})
	if err != nil {
		return command.Receipt{}, err
	}
	hash := sha256.Sum256(raw)
	tx, err := s.DB.Begin(ctx)
	if err != nil {
		return command.Receipt{}, err
	}
	defer func() {
		rollbackCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := tx.Rollback(rollbackCtx); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
			slog.Warn("rollback failed", "error", err)
		}
	}()
	// Serialize matching idempotency keys; a hash collision merely serializes extra requests.
	if _, err = tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1,0))", key); err != nil {
		return command.Receipt{}, err
	}
	var oldHash, response []byte
	err = tx.QueryRow(ctx, "SELECT request_hash,response FROM receipts WHERE key=$1", key).Scan(&oldHash, &response)
	if err == nil {
		if string(oldHash) != string(hash[:]) {
			return command.Receipt{}, order.ErrConflict
		}
		var receipt command.Receipt
		err = json.Unmarshal(response, &receipt)
		return receipt, err
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return command.Receipt{}, err
	}
	o, err := decide(ctx, tx)
	if err != nil {
		return command.Receipt{}, err
	}
	state, err := json.Marshal(o)
	if err != nil {
		return command.Receipt{}, err
	}
	if action == "create" {
		result, err := tx.Exec(ctx, "INSERT INTO orders(id,body) VALUES($1,$2) ON CONFLICT DO NOTHING", id, state)
		if err != nil {
			return command.Receipt{}, err
		}
		if result.RowsAffected() != 1 {
			return command.Receipt{}, order.ErrConflict
		}
	} else {
		if _, err = tx.Exec(ctx, "UPDATE orders SET body=$2 WHERE id=$1", id, state); err != nil {
			return command.Receipt{}, err
		}
	}
	var count int64
	for _, l := range o.Lines {
		count += l.Quantity
	} // Positive prices bound count by the validated total.
	kind := "order.created"
	if action == "cancel" {
		kind = "order.cancelled"
	}
	event := contracts.OrderEvent{EventID: uuid.NewString(), EventType: kind, EventVersion: 1, AggregateID: id, AggregateVersion: o.Version, OccurredAt: time.Now().UTC(), CorrelationID: id, CausationID: key, Payload: contracts.OrderState{Status: o.Status, TotalCents: o.TotalCents, ItemCount: count}}
	payload, err := json.Marshal(event)
	if err != nil {
		return command.Receipt{}, err
	}
	if _, err = tx.Exec(ctx, "INSERT INTO outbox(event_id,aggregate_id,payload) VALUES($1,$2,$3)", event.EventID, id, payload); err != nil {
		return command.Receipt{}, err
	}
	receipt := command.Receipt{ID: id, Version: o.Version, Status: o.Status}
	response, err = json.Marshal(receipt)
	if err != nil {
		return command.Receipt{}, err
	}
	if _, err = tx.Exec(ctx, "INSERT INTO receipts(key,request_hash,response) VALUES($1,$2,$3)", key, hash[:], response); err != nil {
		return command.Receipt{}, err
	}
	if err = tx.Commit(ctx); err != nil {
		return command.Receipt{}, err
	}
	return receipt, nil
}
