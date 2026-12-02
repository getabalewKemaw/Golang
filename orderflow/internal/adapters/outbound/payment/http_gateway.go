package payment

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"orderflow/internal/core/ports"
)

// vendorChargeRequest defines the external payment provider's HTTP JSON payload.
// Kept private to this adapter so vendor schema changes never leak into internal/core.
type vendorChargeRequest struct {
	ReferenceID string `json:"reference_id"`
	AmountCents int64  `json:"amount_cents"`
	Currency    string `json:"currency"`
}

type vendorChargeResponse struct {
	TransactionID string `json:"transaction_id"`
	Status        string `json:"status"`
	Reason        string `json:"reason,omitempty"`
}

// HTTPGateway implements ports.PaymentGateway over HTTP.
type HTTPGateway struct {
	baseURL    string
	httpClient *http.Client
}

// NewHTTPGateway creates an HTTP payment adapter with an explicit request timeout.
func NewHTTPGateway(baseURL string, timeout time.Duration) *HTTPGateway {
	return &HTTPGateway{
		baseURL: baseURL,
		httpClient: &http.Client{
			Timeout: timeout,
		},
	}
}

// Charge calls POST {baseURL}/charges and translates provider responses into port outcomes.
func (gateway *HTTPGateway) Charge(ctx context.Context, orderID string, amountCents int64) (string, error) {
	payload := vendorChargeRequest{
		ReferenceID: orderID,
		AmountCents: amountCents,
		Currency:    "USD",
	}

	encodedBody, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("encode payment request: %w", err)
	}

	endpoint := gateway.baseURL + "/charges"
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(encodedBody))
	if err != nil {
		return "", fmt.Errorf("build payment request: %w", err)
	}
	request.Header.Set("Content-Type", "application/json")

	response, err := gateway.httpClient.Do(request)
	if err != nil {
		return "", fmt.Errorf("payment provider unavailable: %w", err)
	}
	defer response.Body.Close()

	var vendorResponse vendorChargeResponse
	_ = json.NewDecoder(response.Body).Decode(&vendorResponse)

	if response.StatusCode == http.StatusPaymentRequired || vendorResponse.Status == "DECLINED" {
		return "", fmt.Errorf("%w: %s", ports.ErrPaymentDeclined, vendorResponse.Reason)
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return "", fmt.Errorf("payment provider returned status %d", response.StatusCode)
	}

	return vendorResponse.TransactionID, nil
}
