package httpadapter

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"

	"orderflow/internal/core/domain"
	"orderflow/internal/core/ports"
)

type errorResponse struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	RequestID string `json:"request_id,omitempty"`
}

// writeError centralizes HTTP error translation so handlers never duplicate status mapping
// and internal infrastructure failures (like SQL or network errors) are never leaked to clients.
func writeError(responseWriter http.ResponseWriter, request *http.Request, logger *slog.Logger, err error) {
	requestID := RequestIDFromContext(request.Context())

	switch {
	case errors.Is(err, domain.ErrInvalidOrder),
		errors.Is(err, domain.ErrEmptyOrder),
		errors.Is(err, domain.ErrInvalidQuantity):
		writeJSON(responseWriter, http.StatusBadRequest, errorResponse{
			Code:      "INVALID_INPUT",
			Message:   err.Error(),
			RequestID: requestID,
		})

	case errors.Is(err, ports.ErrOrderNotFound),
		errors.Is(err, ports.ErrInventoryNotFound):
		writeJSON(responseWriter, http.StatusNotFound, errorResponse{
			Code:      "NOT_FOUND",
			Message:   err.Error(),
			RequestID: requestID,
		})

	case errors.Is(err, domain.ErrInvalidTransition),
		errors.Is(err, domain.ErrInsufficientStock):
		writeJSON(responseWriter, http.StatusConflict, errorResponse{
			Code:      "CONFLICT",
			Message:   err.Error(),
			RequestID: requestID,
		})

	case errors.Is(err, ports.ErrPaymentDeclined):
		writeJSON(responseWriter, http.StatusPaymentRequired, errorResponse{
			Code:      "PAYMENT_DECLINED",
			Message:   err.Error(),
			RequestID: requestID,
		})

	default:
		if logger != nil {
			logger.Error("unhandled request error",
				"request_id", requestID,
				"method", request.Method,
				"path", request.URL.Path,
				"error", err,
			)
		}
		writeJSON(responseWriter, http.StatusInternalServerError, errorResponse{
			Code:      "INTERNAL_ERROR",
			Message:   "an unexpected error occurred",
			RequestID: requestID,
		})
	}
}

func writeJSON(responseWriter http.ResponseWriter, statusCode int, payload any) {
	responseWriter.Header().Set("Content-Type", "application/json")
	responseWriter.WriteHeader(statusCode)
	_ = json.NewEncoder(responseWriter).Encode(payload)
}
