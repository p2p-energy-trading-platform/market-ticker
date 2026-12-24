package kafka

import (
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
	tradev1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/trade/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"market-ticker-service/internal/domain"
)

var ErrDecode = errors.New("invalid TradeExecuted protobuf")

func DecodeTradeExecuted(payload []byte) (domain.TradeExecution, error) {
	var t domain.TradeExecution
	var msg tradev1.TradeExecuted
	if err := proto.Unmarshal(payload, &msg); err != nil {
		return t, ErrDecode
	}
	for _, field := range []struct {
		value string
		dest  *uuid.UUID
	}{
		{msg.EventId, &t.EventID}, {msg.TradeId, &t.ID}, {msg.BuyOrderId, &t.BuyOrderID}, {msg.SellOrderId, &t.SellOrderID},
		{msg.BuyerUserId, &t.BuyerUserID}, {msg.SellerUserId, &t.SellerUserID},
	} {
		id, err := uuid.Parse(field.value)
		if len(field.value) != 36 || err != nil || id == uuid.Nil {
			return t, errors.New("invalid execution UUID")
		}
		*field.dest = id
	}
	if t.BuyerUserID == t.SellerUserID || t.BuyOrderID == t.SellOrderID {
		return t, errors.New("orders and users must be distinct")
	}
	// The exclusive end of the daily window must also fit a protobuf timestamp.
	if !validTime(msg.ExecutedAt) || !timestamppb.New(msg.ExecutedAt.AsTime().Add(24*time.Hour)).IsValid() {
		return t, errors.New("invalid execution timestamp")
	}
	if msg.Quantity <= 0 || msg.Quantity%100 != 0 || msg.ExecutionPrice <= 0 || msg.GridFeePerKwh < 0 {
		return t, errors.New("invalid execution amounts")
	}
	if strings.ContainsRune(msg.BuyerGridId, 0) || strings.ContainsRune(msg.SellerGridId, 0) {
		return t, errors.New("invalid grid ID")
	}
	t.Price, t.Fee, t.QuantityWh = msg.ExecutionPrice, msg.GridFeePerKwh, msg.Quantity
	t.BuyerGridID, t.SellerGridID, t.GridRuleVersion = msg.BuyerGridId, msg.SellerGridId, msg.GridRuleVersion
	t.ExecutedAt = msg.ExecutedAt.AsTime()
	if slot := msg.GetDeliverySlotStart(); slot != nil {
		if !validTime(slot) || slot.Nanos != 0 || slot.Seconds%1800 != 0 {
			t.InvalidSlot = true
		} else {
			start := slot.AsTime()
			t.DeliverySlotStart = &start
		}
	}
	return t, nil
}

func validTime(t *timestamppb.Timestamp) bool {
	return t != nil && t.IsValid() && !t.AsTime().IsZero() && (t.Seconds != 0 || t.Nanos != 0)
}
