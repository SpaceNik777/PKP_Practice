// Package inbox реализует паттерн Inbox: реестр обработанных сообщений
// консьюмера. Регистрация сообщения и применение бизнес-эффекта обязаны
// выполняться в одной транзакции БД, поэтому Register принимает
// открытую транзакцию, а не собственное соединение.
package inbox

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// ErrMessageIDReused означает, что тот же message_id пришёл с другим
// payload: это не штатная повторная доставка (повторная отправка команды
// создания заказа с тем же телом), а нарушение контракта
// или попытка подмены данных.
var ErrMessageIDReused = errors.New("message id reused with different payload")

// Position фиксирует, откуда брокер доставил сообщение. Смещение
// сохраняется для аудита, но не используется как бизнес-идентификатор:
// при повторной публикации то же событие окажется под другим offset.
type Position struct {
	Topic     string
	Partition int32
	Offset    int64
}

// Register атомарно различает первое поступление сообщения и повтор.
//
// INSERT ... ON CONFLICT DO NOTHING вместо предварительного SELECT:
// два параллельных обработчика могли бы одновременно не найти запись
// и применить эффект дважды. При конфликте сверяется payload_hash:
// совпал — штатная повторная доставка, не совпал — ErrMessageIDReused.
func Register(
	ctx context.Context,
	tx pgx.Tx,
	consumer string,
	messageID string,
	payloadHash []byte,
	position Position,
) (duplicate bool, err error) {
	tag, err := tx.Exec(ctx, `
        INSERT INTO command_inbox (
            consumer_name, message_id, payload_hash, topic, partition_id, offset_id
        ) VALUES ($1, $2, $3, $4, $5, $6)
        ON CONFLICT (consumer_name, message_id) DO NOTHING
    `, consumer, messageID, payloadHash,
		position.Topic, position.Partition, position.Offset)
	if err != nil {
		return false, fmt.Errorf("insert inbox: %w", err)
	}
	if tag.RowsAffected() == 1 {
		return false, nil
	}

	var stored []byte
	err = tx.QueryRow(ctx, `
        SELECT payload_hash
        FROM command_inbox
        WHERE consumer_name = $1 AND message_id = $2
    `, consumer, messageID).Scan(&stored)
	if err != nil {
		return false, fmt.Errorf("read existing inbox: %w", err)
	}
	if !bytes.Equal(stored, payloadHash) {
		return false, ErrMessageIDReused
	}
	return true, nil
}
