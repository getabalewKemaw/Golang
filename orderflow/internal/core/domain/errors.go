package domain

import "errors"

var (
	ErrInvalidOrder      = errors.New("invalid order data")
	ErrEmptyOrder        = errors.New("order must contain at least one item")
	ErrInvalidTransition = errors.New("invalid order status transition")
	ErrInsufficientStock = errors.New("insufficient available stock")
	ErrInvalidQuantity   = errors.New("quantity must be greater than zero")
)
