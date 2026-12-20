package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"time"

	"kpo-vyshmarket/internal/api"
	"kpo-vyshmarket/internal/app"
)

func main() {
	app.Main(run)
}

func run(ctx context.Context) error {
	transport := &http.Transport{
		DialContext:           (&net.Dialer{Timeout: 3 * time.Second}).DialContext,
		ResponseHeaderTimeout: 12 * time.Second,
		IdleConnTimeout:       60 * time.Second,
	}
	defer transport.CloseIdleConnections()
	orders, err := proxy(app.Env("ORDERS_URL", "http://orders:8080"), transport)
	if err != nil {
		return err
	}
	payments, err := proxy(app.Env("PAYMENTS_URL", "http://payments:8080"), transport)
	if err != nil {
		return err
	}
	return app.Serve(ctx, routes(orders, payments))
}

func routes(orders, payments http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path
		switch {
		case path == "/orders" || strings.HasPrefix(path, "/orders/"):
			orders.ServeHTTP(w, r)
		case path == "/accounts" || strings.HasPrefix(path, "/accounts/"):
			payments.ServeHTTP(w, r)
		default:
			api.NotFound(w, r)
		}
	})
}

func proxy(address string, transport *http.Transport) (*httputil.ReverseProxy, error) {
	target, err := url.Parse(address)
	if err != nil || target.Host == "" || target.Scheme != "http" {
		return nil, fmt.Errorf("некорректный адрес HTTP-сервиса %q", address)
	}
	return &httputil.ReverseProxy{
		Transport: transport,
		Rewrite: func(r *httputil.ProxyRequest) {
			r.SetURL(target)
			r.Out.Host = r.In.Host
			r.Out.URL.RawQuery = r.In.URL.RawQuery
			r.SetXForwarded()
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			slog.Warn("сервис недоступен", "path", r.URL.Path, "err", err)
			api.Fail(w, http.StatusBadGateway, "сервис недоступен")
		},
	}, nil
}
