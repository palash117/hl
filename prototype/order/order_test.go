package order_test

import (
	"testing"

	"flashsale/order"
	"flashsale/order/ordertest"
)

func TestMemoryStoreContract(t *testing.T) {
	ordertest.Run(t, func(*testing.T) order.Store { return order.New(nil) })
}
