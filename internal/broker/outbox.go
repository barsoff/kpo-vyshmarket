package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
)

func Save(ctx context.Context, tx pgx.Tx, orderID int64, event any) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("кодировать событие: %w", err)
	}
	_, err = tx.Exec(ctx, "INSERT INTO outbox (order_id, payload) VALUES ($1, $2)", orderID, payload)
	if err != nil {
		return fmt.Errorf("сохранить событие в outbox: %w", err)
	}
	return nil
}

func Publish(ctx context.Context, db *pgxpool.Pool, writer *kafka.Writer) {
	for ctx.Err() == nil {
		attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
		orderID, err := publishOne(attempt, db, writer)
		cancel()
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			Pause(ctx, 250*time.Millisecond)
		case err != nil && ctx.Err() == nil:
			slog.Warn("повтор отправки из outbox", "topic", writer.Topic, "order_id", orderID, "err", err)
			Pause(ctx, time.Second)
		case err == nil:
			slog.Info("событие отправлено", "topic", writer.Topic, "order_id", orderID)
		}
	}
}

func publishOne(ctx context.Context, db *pgxpool.Pool, writer *kafka.Writer) (int64, error) {
	var orderID int64
	var payload []byte
	err := db.QueryRow(ctx, `
		SELECT order_id, payload FROM outbox
		WHERE sent_at IS NULL ORDER BY order_id LIMIT 1
	`).Scan(&orderID, &payload)
	if err != nil {
		return 0, err
	}
	message := kafka.Message{Key: []byte(strconv.FormatInt(orderID, 10)), Value: payload}
	if err := writer.WriteMessages(ctx, message); err != nil {
		return orderID, fmt.Errorf("опубликовать событие: %w", err)
	}
	// запись может отправиться повторно, если подтверждение Kafka получено, а отметка не сохранилась
	_, err = db.Exec(ctx, "UPDATE outbox SET sent_at = now() WHERE order_id = $1 AND sent_at IS NULL", orderID)
	return orderID, err
}
