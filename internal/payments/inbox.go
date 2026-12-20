package payments

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"kpo-vyshmarket/internal/broker"
)

func (s Service) Receive(ctx context.Context, payload []byte) error {
	var event broker.PaymentRequest
	if err := json.Unmarshal(payload, &event); err != nil {
		return fmt.Errorf("%w: запрос оплаты: %v", broker.ErrInvalidEvent, err)
	}
	if strings.TrimSpace(event.MessageID) == "" || strings.ContainsRune(event.MessageID, 0) ||
		event.OrderID <= 0 || event.UserID <= 0 || event.Amount <= 0 {
		return fmt.Errorf("%w: неверные поля запроса оплаты", broker.ErrInvalidEvent)
	}
	// отдельная запись фиксируется до подтверждения сообщения Kafka
	tag, err := s.DB.Exec(ctx, `
		INSERT INTO inbox (message_id, order_id, user_id, amount)
		VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING
	`, event.MessageID, event.OrderID, event.UserID, event.Amount)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 1 {
		slog.Info("запрос оплаты сохранён", "order_id", event.OrderID)
	} else {
		slog.Info("повтор запроса оплаты", "order_id", event.OrderID)
	}
	return nil
}

func (s Service) ProcessInbox(ctx context.Context) {
	for ctx.Err() == nil {
		attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
		event, err := s.processOne(attempt)
		cancel()
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			broker.Pause(ctx, 250*time.Millisecond)
		case err != nil && ctx.Err() == nil:
			slog.Warn("повтор обработки inbox", "order_id", event.OrderID, "err", err)
			broker.Pause(ctx, time.Second)
		case err == nil:
			slog.Info("оплата обработана", "order_id", event.OrderID, "result", event.Result)
		}
	}
}

func (s Service) processOne(ctx context.Context) (broker.PaymentResult, error) {
	var event broker.PaymentResult
	err := pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		var userID, amount int64
		err := tx.QueryRow(ctx, `
			SELECT order_id, user_id, amount FROM inbox
			WHERE result IS NULL ORDER BY order_id LIMIT 1 FOR UPDATE SKIP LOCKED
		`).Scan(&event.OrderID, &userID, &amount)
		if err != nil {
			return err
		}
		// причину отказа определяем в том же снимке данных, в котором началось списание
		err = tx.QueryRow(ctx, `
			WITH debited AS (
				UPDATE accounts SET balance = balance - $2
				WHERE user_id = $1 AND balance >= $2 RETURNING user_id
			)
			SELECT CASE
				WHEN EXISTS (SELECT 1 FROM debited) THEN 'success'
				WHEN EXISTS (SELECT 1 FROM accounts WHERE user_id = $1) THEN 'insufficient_funds'
				ELSE 'no_account'
			END
		`, userID, amount).Scan(&event.Result)
		if err != nil {
			return fmt.Errorf("списать средства: %w", err)
		}
		if _, err := tx.Exec(ctx, "UPDATE inbox SET result = $2 WHERE order_id = $1", event.OrderID, event.Result); err != nil {
			return fmt.Errorf("завершить задачу оплаты: %w", err)
		}
		event.MessageID = broker.Completed + ":" + strconv.FormatInt(event.OrderID, 10)
		return broker.Save(ctx, tx, event.OrderID, event)
	})
	return event, err
}
