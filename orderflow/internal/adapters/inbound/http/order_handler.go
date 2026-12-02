package httpadapter

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"orderflow/internal/core/domain"
	"orderflow/internal/core/ports"
)

// Transport DTOs live exclusively inside the HTTP adapter so core domain structs never carry json tags.
type orderItemRequest struct {
	SKU            string `json:"sku"`
	Quantity       int    `json:"quantity"`
	UnitPriceCents int64  `json:"unit_price_cents"`
}

type createOrderRequest struct {
	OrderID    string             `json:"order_id"`
	CustomerID string             `json:"customer_id"`
	Items      []orderItemRequest `json:"items"`
}

type orderItemResponse struct {
	SKU            string `json:"sku"`
	Quantity       int    `json:"quantity"`
	UnitPriceCents int64  `json:"unit_price_cents"`
}

type orderResponse struct {
	ID         string              `json:"id"`
	CustomerID string              `json:"customer_id"`
	Status     string              `json:"status"`
	Items      []orderItemResponse `json:"items"`
	TotalCents int64               `json:"total_cents"`
	CreatedAt  time.Time           `json:"created_at"`
	UpdatedAt  time.Time           `json:"updated_at"`
}

// OrderHandler translates HTTP REST requests into calls on the OrderUseCases inbound port.
type OrderHandler struct {
	orderUseCases ports.OrderUseCases
	logger        *slog.Logger
}

// NewOrderHandler constructs an HTTP adapter backed by the OrderUseCases port.
func NewOrderHandler(orderUseCases ports.OrderUseCases, logger *slog.Logger) *OrderHandler {
	return &OrderHandler{
		orderUseCases: orderUseCases,
		logger:        logger,
	}
}

// RegisterRoutes attaches all order REST endpoints to the given ServeMux.
func (handler *OrderHandler) RegisterRoutes(router *http.ServeMux) {
	router.HandleFunc("POST /orders", handler.createOrder)
	router.HandleFunc("GET /orders/{id}", handler.getOrder)
	router.HandleFunc("POST /orders/{id}/pay", handler.payOrder)
	router.HandleFunc("POST /orders/{id}/cancel", handler.cancelOrder)
}

func (handler *OrderHandler) createOrder(responseWriter http.ResponseWriter, request *http.Request) {
	var requestBody createOrderRequest
	if err := json.NewDecoder(request.Body).Decode(&requestBody); err != nil {
		writeJSON(responseWriter, http.StatusBadRequest, errorResponse{
			Code:      "INVALID_JSON",
			Message:   "invalid JSON request body",
			RequestID: RequestIDFromContext(request.Context()),
		})
		return
	}

	itemInputs := make([]ports.OrderItemInput, 0, len(requestBody.Items))
	for _, requestItem := range requestBody.Items {
		itemInputs = append(itemInputs, ports.OrderItemInput{
			SKU:            requestItem.SKU,
			Quantity:       requestItem.Quantity,
			UnitPriceCents: requestItem.UnitPriceCents,
		})
	}

	createdOrder, err := handler.orderUseCases.CreateOrder(request.Context(), ports.CreateOrderInput{
		OrderID:    requestBody.OrderID,
		CustomerID: requestBody.CustomerID,
		Items:      itemInputs,
	})
	if err != nil {
		writeError(responseWriter, request, handler.logger, err)
		return
	}

	writeJSON(responseWriter, http.StatusCreated, toOrderResponse(createdOrder))
}

func (handler *OrderHandler) getOrder(responseWriter http.ResponseWriter, request *http.Request) {
	orderID := request.PathValue("id")
	order, err := handler.orderUseCases.GetOrder(request.Context(), orderID)
	if err != nil {
		writeError(responseWriter, request, handler.logger, err)
		return
	}

	writeJSON(responseWriter, http.StatusOK, toOrderResponse(order))
}

func (handler *OrderHandler) payOrder(responseWriter http.ResponseWriter, request *http.Request) {
	orderID := request.PathValue("id")
	paidOrder, err := handler.orderUseCases.PayOrder(request.Context(), orderID)
	if err != nil {
		writeError(responseWriter, request, handler.logger, err)
		return
	}

	writeJSON(responseWriter, http.StatusOK, toOrderResponse(paidOrder))
}

func (handler *OrderHandler) cancelOrder(responseWriter http.ResponseWriter, request *http.Request) {
	orderID := request.PathValue("id")
	cancelledOrder, err := handler.orderUseCases.CancelOrder(request.Context(), orderID)
	if err != nil {
		writeError(responseWriter, request, handler.logger, err)
		return
	}

	writeJSON(responseWriter, http.StatusOK, toOrderResponse(cancelledOrder))
}

func toOrderResponse(order *domain.Order) orderResponse {
	responseItems := make([]orderItemResponse, 0, len(order.Items))
	for _, domainItem := range order.Items {
		responseItems = append(responseItems, orderItemResponse{
			SKU:            domainItem.SKU,
			Quantity:       domainItem.Quantity,
			UnitPriceCents: domainItem.UnitPriceCents,
		})
	}

	return orderResponse{
		ID:         order.ID,
		CustomerID: order.CustomerID,
		Status:     string(order.Status),
		Items:      responseItems,
		TotalCents: order.TotalCents,
		CreatedAt:  order.CreatedAt,
		UpdatedAt:  order.UpdatedAt,
	}
}
