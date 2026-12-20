package payments

import (
	"context"
	"errors"
	"net/http"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"kpo-vyshmarket/internal/api"
)

type Service struct {
	DB *pgxpool.Pool
}

type Account struct {
	UserID  int64 `json:"user_id"`
	Balance int64 `json:"balance"`
}

var (
	errAccountExists = errors.New("счёт уже существует")
	errOverflow      = errors.New("пополнение превышает допустимый баланс")
)

func (s Service) create(ctx context.Context, userID int64) error {
	tag, err := s.DB.Exec(ctx, "INSERT INTO accounts (user_id) VALUES ($1) ON CONFLICT DO NOTHING", userID)
	if err == nil && tag.RowsAffected() == 0 {
		return errAccountExists
	}
	return err
}

func (s Service) topUp(ctx context.Context, userID, amount int64) (Account, error) {
	account := Account{UserID: userID}
	err := s.DB.QueryRow(ctx, `
		UPDATE accounts SET balance = balance + $2 WHERE user_id = $1 RETURNING balance
	`, userID, amount).Scan(&account.Balance)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "22003" {
		return Account{}, errOverflow
	}
	return account, err
}

func (s Service) balance(ctx context.Context, userID int64) (Account, error) {
	account := Account{UserID: userID}
	err := s.DB.QueryRow(ctx, "SELECT balance FROM accounts WHERE user_id = $1", userID).Scan(&account.Balance)
	return account, err
}

func (s Service) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/accounts", api.Route(map[string]api.UserHandler{http.MethodPost: s.createAccount}))
	mux.HandleFunc("/accounts/top-up", api.Route(map[string]api.UserHandler{http.MethodPost: s.topUpAccount}))
	mux.HandleFunc("/accounts/balance", api.Route(map[string]api.UserHandler{http.MethodGet: s.getAccount}))
	mux.HandleFunc("/", api.NotFound)
	return mux
}

func (s Service) createAccount(w http.ResponseWriter, r *http.Request, userID int64) {
	err := s.create(r.Context(), userID)
	if errors.Is(err, errAccountExists) {
		api.Fail(w, http.StatusConflict, errAccountExists.Error())
		return
	}
	if err != nil {
		api.InternalError(w, r, err)
		return
	}
	api.JSON(w, http.StatusCreated, Account{UserID: userID})
}

func (s Service) topUpAccount(w http.ResponseWriter, r *http.Request, userID int64) {
	var input struct {
		Amount int64 `json:"amount"`
	}
	if !api.ReadJSON(w, r, &input) {
		return
	}
	if input.Amount <= 0 {
		api.Fail(w, http.StatusBadRequest, "сумма должна быть положительным целым числом")
		return
	}
	account, err := s.topUp(r.Context(), userID, input.Amount)
	writeAccount(w, r, account, err)
}

func (s Service) getAccount(w http.ResponseWriter, r *http.Request, userID int64) {
	account, err := s.balance(r.Context(), userID)
	writeAccount(w, r, account, err)
}

func writeAccount(w http.ResponseWriter, r *http.Request, account Account, err error) {
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		api.Fail(w, http.StatusNotFound, "счёт не найден")
	case errors.Is(err, errOverflow):
		api.Fail(w, http.StatusConflict, errOverflow.Error())
	case err != nil:
		api.InternalError(w, r, err)
	default:
		api.JSON(w, http.StatusOK, account)
	}
}
