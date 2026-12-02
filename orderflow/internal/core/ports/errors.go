package ports

import "errors"

var (
	ErrOrderNotFound     = errors.New("order not found")
	ErrInventoryNotFound = errors.New("inventory item not found")
	ErrPaymentDeclined   = errors.New("payment was declined")
)
