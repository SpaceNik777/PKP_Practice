// Package outbox реализует выборку и разметку сообщений transactional
// outbox для polling-релея.
//
// Захват пачки выполняется короткой транзакцией: держать транзакцию
// PostgreSQL открытой во время сетевого вызова в Kafka запрещено —
// сетевой таймаут брокера заблокировал бы строки и исчерпал пул
// соединений. Аренда (lease) гарантирует, что после падения релея
// в момент сетевого вызова запись автоматически освободится и будет
// подхвачена заново после истечения срока аренды.
package outbox

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Message — захваченное релеем сообщение.
type Message struct {
	ID          string
	AggregateID string
	Topic       string
	Key         string
	EventType   string
	Payload     []byte
	Headers     map[string]string
	Attempts    int
}

type Store struct {
	pool *pgxpool.Pool
}

func NewStore(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// Claim захватывает до limit готовых сообщений под владельца owner.
//
// Условия готовности: не опубликовано, время следующей попытки наступило,
// предыдущая аренда истекла. NOT EXISTS запрещает захватывать старшую
// версию агрегата, пока остаётся неопубликованной младшая — иначе
// релеи могут опубликовать событие версии N+1 раньше события версии N.
// FOR UPDATE SKIP LOCKED позволяет нескольким релеям
// работать параллельно без взаимных блокировок.
func (s *Store) Claim(
	ctx context.Context,
	owner string,
	limit int,
	lease time.Duration,
) ([]Message, error) {
	rows, err := s.pool.Query(ctx, `
        WITH candidates AS (
            SELECT o.id
            FROM outbox_messages o
            WHERE o.published_at IS NULL
              AND o.next_attempt_at <= now()
              AND (o.locked_until IS NULL OR o.locked_until < now())
              AND NOT EXISTS (
                  SELECT 1
                  FROM outbox_messages earlier
                  WHERE earlier.aggregate_id = o.aggregate_id
                    AND earlier.published_at IS NULL
                    AND earlier.aggregate_version < o.aggregate_version
              )
            ORDER BY o.created_at, o.id
            FOR UPDATE SKIP LOCKED
            LIMIT $2
        )
        UPDATE outbox_messages o
        SET locked_by = $1,
            locked_until = now() + $3::interval
        FROM candidates c
        WHERE o.id = c.id
        RETURNING o.id, o.aggregate_id, o.topic, o.message_key,
                  o.event_type, o.payload, o.headers, o.attempts
    `, owner, limit, lease.String())
	if err != nil {
		return nil, fmt.Errorf("claim outbox: %w", err)
	}
	defer rows.Close()

	var result []Message
	for rows.Next() {
		var message Message
		var headersJSON []byte
		if err := rows.Scan(
			&message.ID, &message.AggregateID, &message.Topic, &message.Key,
			&message.EventType, &message.Payload, &headersJSON, &message.Attempts,
		); err != nil {
			return nil, fmt.Errorf("scan outbox: %w", err)
		}
		if err := json.Unmarshal(headersJSON, &message.Headers); err != nil {
			return nil, fmt.Errorf("decode outbox headers: %w", err)
		}
		result = append(result, message)
	}
	return result, rows.Err()
}

// MarkPublished отмечает сообщение опубликованным. Проверка владельца
// аренды защищает от ситуации, когда аренда была перезахвачена другим
// релеем, а первый всё ещё пытается разметить свою публикацию.
func (s *Store) MarkPublished(ctx context.Context, owner, id string) error {
	tag, err := s.pool.Exec(ctx, `
        UPDATE outbox_messages
        SET published_at = now(), locked_by = NULL, locked_until = NULL, last_error = NULL
        WHERE id = $1 AND locked_by = $2 AND published_at IS NULL
    `, id, owner)
	if err != nil {
		return fmt.Errorf("mark outbox published: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("outbox lease lost for %s", id)
	}
	return nil
}

// MarkFailed увеличивает счётчик попыток, назначает время следующей
// попытки (backoff) и сохраняет причину, обрезанную до 1000 символов.
// Аренда освобождается, чтобы запись могла подхватить другой релей.
// Как и MarkPublished, требует совпадения владельца аренды: если аренда
// была перезахвачена другим релеем, возвращается ошибка lease lost, а
// счётчик попыток не растёт.
func (s *Store) MarkFailed(
	ctx context.Context,
	owner, id string,
	reason string,
	next time.Time,
) error {
	tag, err := s.pool.Exec(ctx, `
        UPDATE outbox_messages
        SET attempts = attempts + 1,
            next_attempt_at = $3,
            last_error = left($4, 1000),
            locked_by = NULL,
            locked_until = NULL
        WHERE id = $1 AND locked_by = $2 AND published_at IS NULL
    `, id, owner, next, reason)
	if err != nil {
		return fmt.Errorf("mark outbox failed: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("outbox lease lost for %s", id)
	}
	return nil
}

// Release снимает активные аренды владельца. Вызывается релеем при
// штатном завершении, чтобы другие релеи подхватили записи сразу,
// не дожидаясь истечения срока аренды. Возвращает число освобождённых
// записей.
func (s *Store) Release(ctx context.Context, owner string) (int64, error) {
	tag, err := s.pool.Exec(ctx, `
        UPDATE outbox_messages
        SET locked_by = NULL, locked_until = NULL
        WHERE locked_by = $1 AND published_at IS NULL
    `, owner)
	if err != nil {
		return 0, fmt.Errorf("release outbox leases: %w", err)
	}
	return tag.RowsAffected(), nil
}
