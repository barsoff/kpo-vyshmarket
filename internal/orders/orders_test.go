package orders

import (
	_ "embed"
	"encoding/json"
	"errors"
	"strconv"
	"testing"

	"kpo-vyshmarket/internal/broker"
	"kpo-vyshmarket/internal/testdb"
)

//go:embed schema.sql
var schema string

func TestOrderValidation(t *testing.T) {
	handler := (Service{}).Routes()
	for _, id := range []string{"", "0", "-1", "12.5", "9223372036854775808"} {
		testdb.Request(t, handler, "GET", "/orders", id, "", 400)
	}
	for _, body := range []string{
		`{}`, `{"amount":0,"description":"заказ"}`, `{"amount":-1,"description":"заказ"}`,
		`{"amount":1.5,"description":"заказ"}`, `{"amount":9223372036854775808,"description":"заказ"}`,
		`{"amount":1}`, `{"amount":1,"description":"  "}`, `{"amount":1,"description":"\u0000"}`,
		`{"amount":1,"description":"заказ"} {}`, `{"amount":1,"description":"заказ","user_id":2}`,
	} {
		testdb.Request(t, handler, "POST", "/orders", "1", body, 400)
	}
	testdb.Request(t, handler, "GET", "/orders/0", "1", "", 400)
	testdb.Request(t, handler, "DELETE", "/orders", "1", "", 405)
}

func TestInvalidResult(t *testing.T) {
	for _, payload := range []string{`{`, `{}`, `{"message_id":"x","order_id":1,"result":"unknown"}`} {
		err := (Service{}).ApplyResult(t.Context(), []byte(payload))
		if !errors.Is(err, broker.ErrInvalidEvent) {
			t.Errorf("ожидалась ошибка события для %s, получено %v", payload, err)
		}
	}
}

func TestOrdersPostgres(t *testing.T) {
	ctx := t.Context()
	db := testdb.Open(t, "TEST_ORDERS_DATABASE_URL", schema)
	service := Service{DB: db}
	err := service.ApplyResult(ctx, []byte(`{"message_id":"x","order_id":99,"result":"success"}`))
	if !errors.Is(err, broker.ErrInvalidEvent) {
		t.Fatalf("результат для отсутствующего заказа: %v", err)
	}
	handler := service.Routes()
	if body := testdb.Request(t, handler, "GET", "/orders", "1", "", 200); body != "[]" {
		t.Fatalf("пустой список: %s", body)
	}
	if _, err := db.Exec(ctx, "ALTER TABLE outbox ADD CONSTRAINT test_failure CHECK (false)"); err != nil {
		t.Fatal(err)
	}
	testdb.Request(t, handler, "POST", "/orders", "1", `{"amount":125,"description":"тетрадь"}`, 500)
	if body := testdb.Request(t, handler, "GET", "/orders", "1", "", 200); body != "[]" {
		t.Fatalf("заказ сохранился без события: %s", body)
	}
	if _, err := db.Exec(ctx, "ALTER TABLE outbox DROP CONSTRAINT test_failure"); err != nil {
		t.Fatal(err)
	}

	var order Order
	body := testdb.Request(t, handler, "POST", "/orders", "1", `{"amount":125,"description":"тетрадь"}`, 201)
	if err := json.Unmarshal([]byte(body), &order); err != nil || order.ID <= 0 ||
		order.UserID != 1 || order.Amount != 125 || order.Description != "тетрадь" || order.Status != "NEW" {
		t.Fatalf("созданный заказ: %s, %v", body, err)
	}
	path := "/orders/" + strconv.FormatInt(order.ID, 10)
	foreign := testdb.Request(t, handler, "GET", path, "2", "", 404)
	missing := testdb.Request(t, handler, "GET", "/orders/999", "2", "", 404)
	if foreign != missing {
		t.Fatalf("разные ответы для чужого и отсутствующего заказов: %s / %s", foreign, missing)
	}
	if body := testdb.Request(t, handler, "GET", "/orders", "2", "", 200); body != "[]" {
		t.Fatalf("в списке другого пользователя есть заказ: %s", body)
	}
	own := testdb.Request(t, handler, "GET", "/orders", "1", "", 200)
	if own != "["+body+"]" {
		t.Fatalf("свой заказ не найден в списке: %s", own)
	}
	var request broker.PaymentRequest
	if err := db.QueryRow(ctx, "SELECT payload FROM outbox WHERE order_id = $1 AND sent_at IS NULL", order.ID).Scan(&request); err != nil {
		t.Fatal(err)
	}
	if request.OrderID != order.ID || request.UserID != order.UserID || request.Amount != order.Amount ||
		request.MessageID != broker.Requested+":"+strconv.FormatInt(order.ID, 10) {
		t.Fatalf("событие заказа: %+v", request)
	}
	for _, result := range []string{broker.Success, broker.Success, broker.NoAccount} {
		event := broker.PaymentResult{MessageID: "result", OrderID: order.ID, Result: result}
		payload, err := json.Marshal(event)
		if err != nil {
			t.Fatal(err)
		}
		if err := service.ApplyResult(ctx, payload); err != nil {
			t.Fatal(err)
		}
	}
	body = testdb.Request(t, handler, "GET", path, "1", "", 200)
	if err := json.Unmarshal([]byte(body), &order); err != nil || order.Status != "FINISHED" {
		t.Fatalf("результат перезаписал конечный статус: %s, %v", body, err)
	}
}
