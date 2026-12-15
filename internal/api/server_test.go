package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestServerHealthAndReadyHandlers(t *testing.T) {
	logger := zerolog.Nop()
	server, err := NewServer(&Config{}, &logger)
	require.NoError(t, err)

	previousHealthy := atomic.SwapInt32(&healthy, 1)
	previousReady := atomic.SwapInt32(&ready, 1)
	t.Cleanup(func() {
		atomic.StoreInt32(&healthy, previousHealthy)
		atomic.StoreInt32(&ready, previousReady)
	})

	for _, path := range []string{"/healthz", "/readyz"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		recorder := httptest.NewRecorder()
		server.router.ServeHTTP(recorder, req)

		assert.Equal(t, http.StatusOK, recorder.Code)
		var body map[string]string
		require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &body))
		assert.Equal(t, "OK", body["status"])
	}

	atomic.StoreInt32(&healthy, 0)
	atomic.StoreInt32(&ready, 0)
	for _, path := range []string{"/healthz", "/readyz"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		recorder := httptest.NewRecorder()
		server.router.ServeHTTP(recorder, req)

		assert.Equal(t, http.StatusServiceUnavailable, recorder.Code)
	}
}

func TestServerHealthCheck(t *testing.T) {
	logger := zerolog.Nop()
	server, err := NewServer(&Config{}, &logger)
	require.NoError(t, err)

	previousHealthy := atomic.SwapInt32(&healthy, 1)
	previousReady := atomic.SwapInt32(&ready, 1)
	t.Cleanup(func() {
		atomic.StoreInt32(&healthy, previousHealthy)
		atomic.StoreInt32(&ready, previousReady)
	})

	healthyCheck := false
	server.SetHealthCheck(func() bool { return healthyCheck })

	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	recorder := httptest.NewRecorder()
	server.router.ServeHTTP(recorder, req)
	assert.Equal(t, http.StatusServiceUnavailable, recorder.Code)

	readyReq := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	readyRecorder := httptest.NewRecorder()
	server.router.ServeHTTP(readyRecorder, readyReq)
	assert.Equal(t, http.StatusOK, readyRecorder.Code)

	healthyCheck = true
	recorder = httptest.NewRecorder()
	server.router.ServeHTTP(recorder, req)
	assert.Equal(t, http.StatusOK, recorder.Code)
}

func TestServerMetricsHandler(t *testing.T) {
	logger := zerolog.Nop()
	server, err := NewServer(&Config{}, &logger)
	require.NoError(t, err)

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	recorder := httptest.NewRecorder()
	server.router.ServeHTTP(recorder, req)

	assert.Equal(t, http.StatusOK, recorder.Code)
	assert.NotEmpty(t, recorder.Body.String())
}

func TestJSONResponse(t *testing.T) {
	logger := zerolog.Nop()
	server, err := NewServer(&Config{}, &logger)
	require.NoError(t, err)

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	recorder := httptest.NewRecorder()
	server.JSONResponse(recorder, req, map[string]string{"status": "OK"})

	assert.Equal(t, http.StatusOK, recorder.Code)
	assert.Equal(t, "application/json; charset=utf-8", recorder.Header().Get("Content-Type"))
	assert.Equal(t, "nosniff", recorder.Header().Get("X-Content-Type-Options"))
	assert.JSONEq(t, `{"status":"OK"}`, recorder.Body.String())

	recorder = httptest.NewRecorder()
	server.JSONResponseCode(recorder, req, map[string]string{"error": "bad request"}, http.StatusBadRequest)
	assert.Equal(t, http.StatusBadRequest, recorder.Code)
	assert.JSONEq(t, `{"error":"bad request"}`, recorder.Body.String())

	recorder = httptest.NewRecorder()
	server.JSONResponse(recorder, req, make(chan int))
	assert.Equal(t, http.StatusInternalServerError, recorder.Code)
}
