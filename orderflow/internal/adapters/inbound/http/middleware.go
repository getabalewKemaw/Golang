package httpadapter

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"sync/atomic"
	"time"
)

type requestIDContextKey struct{}

var requestSequence atomic.Uint64

// RequestIDFromContext returns the correlation ID attached by ObservabilityMiddleware.
func RequestIDFromContext(ctx context.Context) string {
	if requestID, ok := ctx.Value(requestIDContextKey{}).(string); ok {
		return requestID
	}
	return ""
}

type statusRecorder struct {
	http.ResponseWriter
	statusCode int
}

func (recorder *statusRecorder) WriteHeader(statusCode int) {
	recorder.statusCode = statusCode
	recorder.ResponseWriter.WriteHeader(statusCode)
}

// ObservabilityMiddleware assigns or preserves X-Request-ID and logs structured HTTP metrics.
func ObservabilityMiddleware(logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(responseWriter http.ResponseWriter, request *http.Request) {
		startedAt := time.Now()

		requestID := request.Header.Get("X-Request-ID")
		if requestID == "" {
			requestID = fmt.Sprintf("req-%d", requestSequence.Add(1))
		}

		responseWriter.Header().Set("X-Request-ID", requestID)
		enrichedContext := context.WithValue(request.Context(), requestIDContextKey{}, requestID)
		recorder := &statusRecorder{
			ResponseWriter: responseWriter,
			statusCode:     http.StatusOK,
		}

		next.ServeHTTP(recorder, request.WithContext(enrichedContext))

		if logger != nil {
			logger.Info("http request completed",
				"request_id", requestID,
				"method", request.Method,
				"path", request.URL.Path,
				"status", recorder.statusCode,
				"duration_ms", time.Since(startedAt).Milliseconds(),
			)
		}
	})
}
