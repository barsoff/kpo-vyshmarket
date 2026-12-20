package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestGateway(t *testing.T) {
	transport := &http.Transport{}
	defer transport.CloseIdleConnections()
	backend := func(name string) (*httptest.Server, http.Handler) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Service", name)
			w.Header().Set("X-User-ID", r.Header.Get("X-User-ID"))
			w.WriteHeader(http.StatusAccepted)
			io.WriteString(w, r.Method+" "+r.RequestURI+" ")
			io.Copy(w, r.Body)
		}))
		t.Cleanup(server.Close)
		handler, err := proxy(server.URL, transport)
		if err != nil {
			t.Fatal(err)
		}
		return server, handler
	}
	ordersServer, orders := backend("orders")
	_, payments := backend("payments")
	gateway := routes(orders, payments)
	for _, tc := range []struct{ method, path, body, service string }{
		{"POST", "/orders", `{"amount":500,"description":"тетрадь"}`, "orders"},
		{"GET", "/orders", "", "orders"},
		{"GET", "/orders/42", "", "orders"},
		{"POST", "/accounts", "", "payments"},
		{"POST", "/accounts/top-up", `{"amount":500}`, "payments"},
		{"GET", "/accounts/balance", "", "payments"},
	} {
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
		req.Header.Set("X-User-ID", "7")
		resp := httptest.NewRecorder()
		gateway.ServeHTTP(resp, req)
		if resp.Code != 202 || resp.Header().Get("Service") != tc.service || resp.Header().Get("X-User-ID") != "7" ||
			resp.Body.String() != tc.method+" "+tc.path+" "+tc.body {
			t.Errorf("%s %s: получено %d, %v, %q", tc.method, tc.path, resp.Code, resp.Header(), resp.Body)
		}
	}
	ordersServer.Close()
	for path, status := range map[string]int{"/orders": 502, "/orders-extra": 404, "/accounts/balance": 202} {
		resp := httptest.NewRecorder()
		gateway.ServeHTTP(resp, httptest.NewRequest("GET", path, nil))
		if resp.Code != status {
			t.Errorf("%s: ожидался код %d, получен %d", path, status, resp.Code)
		}
	}
}
