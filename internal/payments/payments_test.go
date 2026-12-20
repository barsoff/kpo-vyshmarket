package payments

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"kpo-vyshmarket/internal/broker"
	"kpo-vyshmarket/internal/testdb"
)

//go:embed schema.sql
var schema string

func TestTopUpValidation(t *testing.T) {
	handler := (Service{}).Routes()
	for _, body := range []string{
		`{}`, `null`, `{"amount":0}`, `{"amount":-1}`, `{"amount":1.5}`, `{"amount":"5"}`,
		`{"amount":9223372036854775808}`, `{"amount":10} []`,
	} {
		testdb.Request(t, handler, "POST", "/accounts/top-up", "1", body, 400)
	}
	testdb.Request(t, handler, "GET", "/accounts/balance", "", "", 400)
}

func TestInvalidRequest(t *testing.T) {
	for _, payload := range []string{`{`, `{}`, `{"message_id":"x","order_id":1,"user_id":7,"amount":-1}`} {
		err := (Service{}).Receive(t.Context(), []byte(payload))
		if !errors.Is(err, broker.ErrInvalidEvent) {
			t.Errorf("ожидалась ошибка события для %s, получено %v", payload, err)
		}
	}
}

func TestAccountsPostgres(t *testing.T) {
	service := Service{DB: testdb.Open(t, "TEST_PAYMENTS_DATABASE_URL", schema)}
	handler := service.Routes()
	testdb.Request(t, handler, "GET", "/accounts/balance", "2", "", 404)
	testdb.Request(t, handler, "POST", "/accounts/top-up", "2", `{"amount":100}`, 404)
	testdb.Request(t, handler, "POST", "/accounts", "1", "", 201)
	testdb.Request(t, handler, "POST", "/accounts", "1", "", 409)
	testdb.Request(t, handler, "POST", "/accounts", "2", "", 201)
	testdb.Request(t, handler, "POST", "/accounts/top-up", "1", `{"amount":9223372036854775807}`, 200)
	testdb.Request(t, handler, "POST", "/accounts/top-up", "1", `{"amount":1}`, 409)
	checkBalance(t, service, 1, math.MaxInt64)
	checkBalance(t, service, 2, 0)
}

func TestInboxPostgres(t *testing.T) {
	db := testdb.Open(t, "TEST_PAYMENTS_DATABASE_URL", schema)
	service := Service{DB: db}
	ctx := t.Context()
	if err := service.create(ctx, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := service.topUp(ctx, 1, 150); err != nil {
		t.Fatal(err)
	}
	event := broker.PaymentRequest{MessageID: "first", OrderID: 1, UserID: 1, Amount: 100}
	receive(t, service, event)
	receive(t, service, event)
	// тот же message_id с другим order_id тоже не создаёт задачу
	event.OrderID = 10
	receive(t, service, event)

	if _, err := db.Exec(ctx, "ALTER TABLE outbox ADD CONSTRAINT test_failure CHECK (false)"); err != nil {
		t.Fatal(err)
	}
	if _, err := service.processOne(ctx); err == nil || errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("ожидалась ошибка записи результата, получено: %v", err)
	}
	checkBalance(t, service, 1, 150)
	if _, err := db.Exec(ctx, "ALTER TABLE outbox DROP CONSTRAINT test_failure"); err != nil {
		t.Fatal(err)
	}

	reopened, err := pgxpool.NewWithConfig(ctx, db.Config())
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	restarted := Service{DB: reopened}
	event.OrderID = 1
	process(t, restarted, 1, broker.Success)
	event.MessageID = "duplicate-for-order"
	receive(t, service, event)
	checkEmpty(t, service)
	checkBalance(t, service, 1, 50)

	event = broker.PaymentRequest{MessageID: "unfunded", OrderID: 2, UserID: 1, Amount: 100}
	receive(t, service, event)
	process(t, service, 2, broker.InsufficientFunds)
	if _, err := service.topUp(ctx, 1, 100); err != nil {
		t.Fatal(err)
	}
	receive(t, service, event)
	event.MessageID = "unfunded-retry"
	receive(t, service, event)
	checkEmpty(t, service)
	checkBalance(t, service, 1, 150)

	event = broker.PaymentRequest{MessageID: "no-account", OrderID: 3, UserID: 2, Amount: 100}
	receive(t, service, event)
	process(t, service, 3, broker.NoAccount)
	if err := service.create(ctx, 2); err != nil {
		t.Fatal(err)
	}
	if _, err := service.topUp(ctx, 2, 100); err != nil {
		t.Fatal(err)
	}
	event.MessageID = "no-account-retry"
	receive(t, service, event)
	checkEmpty(t, service)
	checkBalance(t, service, 2, 100)
}

func TestConcurrentBalancePostgres(t *testing.T) {
	const attempts = 20
	service := Service{DB: testdb.Open(t, "TEST_PAYMENTS_DATABASE_URL", schema)}
	ctx := t.Context()
	if err := service.create(ctx, 1); err != nil {
		t.Fatal(err)
	}
	for _, err := range parallelOnAccount(t, service, attempts, func(ctx context.Context) error {
		_, err := service.topUp(ctx, 1, 5000)
		return err
	}) {
		if err != nil {
			t.Fatal(err)
		}
	}
	checkBalance(t, service, 1, 100000)
	for id := int64(1); id <= attempts; id++ {
		receive(t, service, broker.PaymentRequest{
			MessageID: strconv.FormatInt(id, 10), OrderID: id, UserID: 1, Amount: 10000,
		})
	}
	for _, err := range parallelOnAccount(t, service, attempts, func(ctx context.Context) error {
		_, err := service.processOne(ctx)
		return err
	}) {
		if err != nil {
			t.Fatal(err)
		}
	}
	var paid, rejected int
	err := service.DB.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE result = 'success'),
		       count(*) FILTER (WHERE result = 'insufficient_funds')
		FROM inbox
	`).Scan(&paid, &rejected)
	if err != nil || paid != 10 || rejected != 10 {
		t.Fatalf("успешных: %d, отказов: %d, ошибка: %v", paid, rejected, err)
	}
	checkBalance(t, service, 1, 0)
}

func parallelOnAccount(t *testing.T, service Service, count int, operation func(context.Context) error) []error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	lock, err := service.DB.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lock.Rollback(ctx) }()
	if _, err := lock.Exec(ctx, "SELECT 1 FROM accounts WHERE user_id = 1 FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	results := make(chan error, count)
	for range count {
		go func() { results <- operation(ctx) }()
	}
	// снимаем блокировку после того, как все операции получили отдельные соединения
	for int(service.DB.Stat().AcquiredConns()) < count+1 {
		select {
		case <-ctx.Done():
			t.Fatal("операции не заняли отдельные соединения")
		case <-time.After(10 * time.Millisecond):
		}
	}
	if err := lock.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	errs := make([]error, 0, count)
	for range count {
		errs = append(errs, <-results)
	}
	return errs
}

func receive(t *testing.T, service Service, event broker.PaymentRequest) {
	t.Helper()
	payload, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	if err := service.Receive(t.Context(), payload); err != nil {
		t.Fatal(err)
	}
}

func process(t *testing.T, service Service, orderID int64, result string) {
	t.Helper()
	event, err := service.processOne(t.Context())
	if err != nil || event.OrderID != orderID || event.Result != result {
		t.Fatalf("результат оплаты: %+v, ошибка: %v", event, err)
	}
	var saved broker.PaymentResult
	var outcome string
	err = service.DB.QueryRow(t.Context(), `
		SELECT inbox.result, outbox.payload FROM inbox JOIN outbox USING (order_id)
		WHERE order_id = $1 AND sent_at IS NULL
	`, orderID).Scan(&outcome, &saved)
	if err != nil || saved != event || outcome != result {
		t.Fatalf("записи оплаты: %s, %+v, ошибка: %v", outcome, saved, err)
	}
}

func checkEmpty(t *testing.T, service Service) {
	t.Helper()
	if event, err := service.processOne(t.Context()); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("неожиданная задача: %+v, ошибка: %v", event, err)
	}
}

func checkBalance(t *testing.T, service Service, userID, want int64) {
	t.Helper()
	account, err := service.balance(t.Context(), userID)
	if err != nil || account.Balance != want {
		t.Fatalf("баланс пользователя %d: %d, ожидался %d, ошибка: %v", userID, account.Balance, want, err)
	}
}
