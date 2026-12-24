package kafka

import (
	tradev1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/trade/v1"
	"google.golang.org/protobuf/proto"
)

// DecodeTradeExecuted decodes the wire format only. Callers must validate the fill before use.
func DecodeTradeExecuted(payload []byte) (*tradev1.TradeExecuted, error) {
	var msg tradev1.TradeExecuted
	if err := proto.Unmarshal(payload, &msg); err != nil {
		return nil, err
	}
	return &msg, nil
}
