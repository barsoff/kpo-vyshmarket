package orders

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"kpo-vyshmarket/internal/broker"
)

type Order struct {
	ID          int64  `json:"id"`
	UserID      int64  `json:"user_id"`
	Amount      int64  `json:"amount"`
	Description string `json:"description"`
	Status      string `json:"status"`
}

type Service struct {
	DB *pgxpool.Pool
}

func (s Service) create(ctx context.Context, userID, amount int64, description string) (Order, error) {
	order := Order{UserID: userID, Amount: amount, Description: description, Status: "NEW"}
	err := pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `
			INSERT INTO orders (user_id, amount, description, status)
			VALUES ($1, $2, $3, $4) RETURNING id
		`, userID, amount, description, order.Status).Scan(&order.ID)
		if err != nil {
			return err
		}
		event := broker.PaymentRequest{
			MessageID: broker.Requested + ":" + strconv.FormatInt(order.ID, 10),
			OrderID:   order.ID, UserID: userID, Amount: amount,
		}
		return broker.Save(ctx, tx, order.ID, event)
	})
	if err != nil {
		return Order{}, err
	}
	slog.Info("заказ создан", "order_id", order.ID, "status", order.Status)
	return order, nil
}

func (s Service) list(ctx context.Context, userID int64) ([]Order, error) {
	rows, err := s.DB.Query(ctx, `
		SELECT id, user_id, amount, description, status FROM orders WHERE user_id = $1 ORDER BY id DESC
	`, userID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Order])
}

func (s Service) get(ctx context.Context, userID, orderID int64) (Order, error) {
	var order Order
	err := s.DB.QueryRow(ctx, `
		SELECT id, user_id, amount, description, status FROM orders WHERE user_id = $1 AND id = $2
	`, userID, orderID).Scan(&order.ID, &order.UserID, &order.Amount, &order.Description, &order.Status)
	return order, err
}

func (s Service) ApplyResult(ctx context.Context, payload []byte) error {
	var event broker.PaymentResult
	if err := json.Unmarshal(payload, &event); err != nil {
		return fmt.Errorf("%w: результат оплаты: %v", broker.ErrInvalidEvent, err)
	}
	if event.OrderID <= 0 || strings.TrimSpace(event.MessageID) == "" || strings.ContainsRune(event.MessageID, 0) {
		return fmt.Errorf("%w: неверные идентификаторы результата оплаты", broker.ErrInvalidEvent)
	}
	var status string
	switch event.Result {
	case broker.Success:
		status = "FINISHED"
	case broker.NoAccount, broker.InsufficientFunds:
		status = "CANCELLED"
	default:
		return fmt.Errorf("%w: неизвестный результат оплаты", broker.ErrInvalidEvent)
	}
	tag, err := s.DB.Exec(ctx, "UPDATE orders SET status = $2 WHERE id = $1 AND status = 'NEW'", event.OrderID, status)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		var current string
		err := s.DB.QueryRow(ctx, "SELECT status FROM orders WHERE id = $1", event.OrderID).Scan(&current)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("%w: заказ %d не найден", broker.ErrInvalidEvent, event.OrderID)
		}
		return err
	}
	slog.Info("статус заказа обновлён", "order_id", event.OrderID, "status", status, "result", event.Result)
	return nil
}
