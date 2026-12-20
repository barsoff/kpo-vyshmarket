package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"
)

type UserHandler func(http.ResponseWriter, *http.Request, int64)

func Route(methods map[string]UserHandler) http.HandlerFunc {
	allowed := make([]string, 0, len(methods))
	for method := range methods {
		allowed = append(allowed, method)
	}
	sort.Strings(allowed)
	allow := strings.Join(allowed, ", ")
	return func(w http.ResponseWriter, r *http.Request) {
		handle, ok := methods[r.Method]
		if !ok {
			w.Header().Set("Allow", allow)
			Fail(w, http.StatusMethodNotAllowed, "метод не поддерживается")
			return
		}
		values := r.Header.Values("X-User-ID")
		if len(values) != 1 {
			Fail(w, http.StatusBadRequest, "укажите один X-User-ID")
			return
		}
		userID, ok := PositiveID(values[0])
		if !ok {
			Fail(w, http.StatusBadRequest, "X-User-ID должен быть положительным целым числом")
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		handle(w, r.WithContext(ctx), userID)
	}
}

func PositiveID(value string) (int64, bool) {
	id, err := strconv.ParseInt(value, 10, 64)
	return id, err == nil && id > 0
}

func ReadJSON(w http.ResponseWriter, r *http.Request, value any) bool {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10))
	decoder.DisallowUnknownFields()
	err := decoder.Decode(value)
	if err == nil {
		if err = decoder.Decode(new(json.RawMessage)); errors.Is(err, io.EOF) {
			return true
		}
	}
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		Fail(w, http.StatusRequestEntityTooLarge, "тело запроса слишком большое")
	} else {
		Fail(w, http.StatusBadRequest, "некорректное тело запроса")
	}
	return false
}

func JSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(value); err != nil {
		slog.Warn("не удалось отправить HTTP-ответ", "err", err)
	}
}

func Fail(w http.ResponseWriter, status int, message string) {
	JSON(w, status, struct {
		Message string `json:"message"`
	}{message})
}

func NotFound(w http.ResponseWriter, _ *http.Request) {
	Fail(w, http.StatusNotFound, "маршрут не найден")
}

func InternalError(w http.ResponseWriter, r *http.Request, err error) {
	slog.Error("ошибка HTTP-операции", "method", r.Method, "path", r.URL.Path, "err", err)
	Fail(w, http.StatusInternalServerError, "внутренняя ошибка сервиса")
}
