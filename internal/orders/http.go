package orders

import (
	"errors"
	"net/http"
	"strings"

	"github.com/jackc/pgx/v5"

	"kpo-vyshmarket/internal/api"
)

func (s Service) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/orders", api.Route(map[string]api.UserHandler{
		http.MethodPost: s.createOrder,
		http.MethodGet:  s.listOrders,
	}))
	mux.HandleFunc("/orders/{id}", api.Route(map[string]api.UserHandler{http.MethodGet: s.getOrder}))
	mux.HandleFunc("/", api.NotFound)
	return mux
}

func (s Service) createOrder(w http.ResponseWriter, r *http.Request, userID int64) {
	var input struct {
		Amount      int64  `json:"amount"`
		Description string `json:"description"`
	}
	if !api.ReadJSON(w, r, &input) {
		return
	}
	if input.Amount <= 0 {
		api.Fail(w, http.StatusBadRequest, "сумма должна быть положительным целым числом")
		return
	}
	if strings.TrimSpace(input.Description) == "" || strings.ContainsRune(input.Description, 0) {
		api.Fail(w, http.StatusBadRequest, "укажите описание заказа")
		return
	}
	order, err := s.create(r.Context(), userID, input.Amount, input.Description)
	if err != nil {
		api.InternalError(w, r, err)
		return
	}
	api.JSON(w, http.StatusCreated, order)
}

func (s Service) listOrders(w http.ResponseWriter, r *http.Request, userID int64) {
	orders, err := s.list(r.Context(), userID)
	if err != nil {
		api.InternalError(w, r, err)
		return
	}
	api.JSON(w, http.StatusOK, orders)
}

func (s Service) getOrder(w http.ResponseWriter, r *http.Request, userID int64) {
	orderID, ok := api.PositiveID(r.PathValue("id"))
	if !ok {
		api.Fail(w, http.StatusBadRequest, "идентификатор заказа должен быть положительным целым числом")
		return
	}
	order, err := s.get(r.Context(), userID, orderID)
	if errors.Is(err, pgx.ErrNoRows) {
		api.Fail(w, http.StatusNotFound, "заказ не найден")
		return
	}
	if err != nil {
		api.InternalError(w, r, err)
		return
	}
	api.JSON(w, http.StatusOK, order)
}
