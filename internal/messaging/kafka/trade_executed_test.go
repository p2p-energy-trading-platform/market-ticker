package kafka

import (
	"testing"

	"github.com/google/uuid"
	tradev1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/trade/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func fixture() *tradev1.TradeExecuted {
	return &tradev1.TradeExecuted{
		EventId: uuid.NewString(), TradeId: uuid.NewString(),
		BuyOrderId: uuid.NewString(), SellOrderId: uuid.NewString(),
		BuyerUserId: uuid.NewString(), SellerUserId: uuid.NewString(),
		BuyerGridId: "grid01", SellerGridId: "grid02", GridRuleVersion: 7,
		ExecutionPrice: 4600, GridFeePerKwh: 400, Quantity: 2000,
		ExecutedAt: &timestamppb.Timestamp{Seconds: 1797761710, Nanos: 1},
	}
}

func encode(t *testing.T, msg proto.Message) []byte {
	t.Helper()
	b, err := proto.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestDeliverySlotCompatibility(t *testing.T) {
	msg := fixture()
	legacy := encode(t, msg)
	trade, err := DecodeTradeExecuted(legacy)
	if err != nil || trade.InvalidSlot || trade.DeliverySlotStart != nil || trade.Price != 4600 || trade.ExecutedAt.Nanosecond() != 1 {
		t.Fatalf("legacy fill: %v %v", trade, err)
	}
	for _, slot := range []*timestamppb.Timestamp{
		{Seconds: 1797768000}, {Seconds: 1797768001}, {Seconds: 1797768000, Nanos: 1}, {Seconds: 999999999999}, {},
	} {
		msg.DeliverySlotStart = slot
		payload := encode(t, msg)
		got, err := DecodeTradeExecuted(payload)
		valid := slot.Seconds == 1797768000 && slot.Nanos == 0
		if err != nil || got.Fill != trade.Fill || got.InvalidSlot == valid || (got.DeliverySlotStart != nil) != valid {
			t.Fatalf("slot %v: %v %v", slot, got, err)
		}
		if valid && !got.DeliverySlotStart.Equal(slot.AsTime()) {
			t.Fatal("wrong slot")
		}
	}
}

func TestRejectedTrades(t *testing.T) {
	if _, err := DecodeTradeExecuted([]byte{0xff}); err != ErrDecode {
		t.Fatal("accepted malformed bytes")
	}
	for name, change := range map[string]func(*tradev1.TradeExecuted){
		"event":        func(m *tradev1.TradeExecuted) { m.EventId = "" },
		"nil UUID":     func(m *tradev1.TradeExecuted) { m.TradeId = uuid.Nil.String() },
		"user":         func(m *tradev1.TradeExecuted) { m.BuyerUserId = m.SellerUserId },
		"order":        func(m *tradev1.TradeExecuted) { m.BuyOrderId = m.SellOrderId },
		"missing time": func(m *tradev1.TradeExecuted) { m.ExecutedAt = nil },
		"nanos":        func(m *tradev1.TradeExecuted) { m.ExecutedAt.Nanos = -1 },
		"price":        func(m *tradev1.TradeExecuted) { m.ExecutionPrice = 0 },
		"fee":          func(m *tradev1.TradeExecuted) { m.GridFeePerKwh = -1 },
		"step":         func(m *tradev1.TradeExecuted) { m.Quantity = 150 },
		"quantity":     func(m *tradev1.TradeExecuted) { m.Quantity = 0 },
	} {
		t.Run(name, func(t *testing.T) {
			m := fixture()
			change(m)
			if _, err := DecodeTradeExecuted(encode(t, m)); err == nil {
				t.Fatal("accepted invalid fill")
			}
		})
	}
}
