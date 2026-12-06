package source

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestAPISourceCRUDExpirationAndWhitelist(t *testing.T) {
	src, err := NewAPISource(map[string]any{"name": "test_api"}, nil, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewAPISource: %v", err)
	}
	if err := src.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer src.Stop()

	mux := http.NewServeMux()
	src.RegisterRoutes(mux)

	doReq := func(method, path string, body any) *httptest.ResponseRecorder {
		t.Helper()
		var buf bytes.Buffer
		if body != nil {
			if err := json.NewEncoder(&buf).Encode(body); err != nil {
				t.Fatal(err)
			}
		}
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(method, path, &buf)
		req.Header.Set("Content-Type", "application/json")
		mux.ServeHTTP(rec, req)
		return rec
	}

	// 1. PUT without expiration -> 201, GET returns source + null expiration.
	staticA := map[string]any{
		"source_class": "tellapart.aurproxy.source.StaticProxySource",
		"name":         "s1",
		"host":         "127.0.0.1",
		"port":         float64(8080),
	}
	putResp := doReq(http.MethodPut, "/api/source/test_api/source/static_a/", map[string]any{"source": staticA})
	if putResp.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d: %s", putResp.Code, putResp.Body.String())
	}
	getResp := doReq(http.MethodGet, "/api/source/test_api/source/static_a/", nil)
	if getResp.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", getResp.Code)
	}
	var payload map[string]any
	if err := json.Unmarshal(getResp.Body.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	if payload["expiration"] != nil {
		t.Fatalf("expected nil expiration, got %v", payload["expiration"])
	}
	if len(src.Endpoints()) != 1 || src.Endpoints()[0].Port != 8080 {
		t.Fatalf("expected endpoint 127.0.0.1:8080, got %+v", src.Endpoints())
	}

	// 2. PUT with future expiration (> 1m) -> 201, GET returns string expiration.
	exp := time.Now().Add(2 * time.Minute).Format(time.RFC3339)
	staticB := map[string]any{
		"source_class": "tellapart.aurproxy.source.StaticProxySource",
		"name":         "s2",
		"host":         "127.0.0.1",
		"port":         float64(8081),
	}
	putRespB := doReq(http.MethodPut, "/api/source/test_api/source/static_b/", map[string]any{
		"source":     staticB,
		"expiration": exp,
	})
	if putRespB.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d: %s", putRespB.Code, putRespB.Body.String())
	}
	getRespB := doReq(http.MethodGet, "/api/source/test_api/source/static_b/", nil)
	if getRespB.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", getRespB.Code)
	}
	var payloadB map[string]any
	if err := json.Unmarshal(getRespB.Body.Bytes(), &payloadB); err != nil {
		t.Fatal(err)
	}
	if _, ok := payloadB["expiration"].(string); !ok {
		t.Fatalf("expected string expiration, got %T (%v)", payloadB["expiration"], payloadB["expiration"])
	}

	// 3. Past / too-soon expiration -> 400.
	soon := time.Now().Add(10 * time.Second).Format(time.RFC3339)
	if rec := doReq(http.MethodPut, "/api/source/test_api/source/bad_exp/", map[string]any{
		"source":     staticB,
		"expiration": soon,
	}); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for too-soon expiration, got %d", rec.Code)
	}

	// 4. Disallowed source_class -> 403.
	if rec := doReq(http.MethodPut, "/api/source/test_api/source/disallowed/", map[string]any{
		"source": map[string]any{
			"source_class": "tellapart.aurproxy.source.MesosMasterProxySource",
		},
	}); rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for non-whitelisted source_class, got %d", rec.Code)
	}

	// 5. GET list returns both managed sources.
	listResp := doReq(http.MethodGet, "/api/source/test_api/sources", nil)
	if listResp.Code != http.StatusOK {
		t.Fatalf("expected 200 for /sources, got %d", listResp.Code)
	}
	var listPayload struct {
		Sources []string `json:"sources"`
	}
	if err := json.Unmarshal(listResp.Body.Bytes(), &listPayload); err != nil {
		t.Fatal(err)
	}
	if len(listPayload.Sources) != 2 || listPayload.Sources[0] != "static_a" || listPayload.Sources[1] != "static_b" {
		t.Fatalf("unexpected sources list: %v", listPayload.Sources)
	}

	// 6. DELETE removes source and its endpoint.
	if rec := doReq(http.MethodDelete, "/api/source/test_api/source/static_a/", nil); rec.Code != http.StatusNoContent {
		t.Fatalf("expected 204 on DELETE, got %d", rec.Code)
	}
	if rec := doReq(http.MethodGet, "/api/source/test_api/source/static_a/", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 after DELETE, got %d", rec.Code)
	}
	if len(src.Endpoints()) != 1 || src.Endpoints()[0].Port != 8081 {
		t.Fatalf("expected only port 8081 remaining, got %+v", src.Endpoints())
	}

	// 7. Stop clears remaining managed sources.
	src.Stop()
	if len(src.Endpoints()) != 0 {
		t.Fatalf("expected 0 endpoints after Stop, got %+v", src.Endpoints())
	}
}
