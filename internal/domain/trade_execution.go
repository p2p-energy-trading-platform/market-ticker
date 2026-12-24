package domain

import (
	"time"

	"github.com/google/uuid"
)

// Fill contains the immutable execution fields compared on replay.
type Fill struct {
	BuyOrderID, SellOrderID   uuid.UUID
	BuyerUserID, SellerUserID uuid.UUID
	BuyerGridID, SellerGridID string
	GridRuleVersion           uint32
	ExecutedAt                time.Time
	Price, Fee, QuantityWh    int64
}

type TradeExecution struct {
	Fill
	ID, EventID       uuid.UUID
	DeliverySlotStart *time.Time
	InvalidSlot       bool
}

type Source struct {
	Topic     string
	Partition int32
	Offset    int64
	Value     []byte
}
