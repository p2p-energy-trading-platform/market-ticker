//go:build integration

package integration_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	marketv1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/market/v1"
	tradev1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/trade/v1"
	kafkacontainer "github.com/testcontainers/testcontainers-go/modules/kafka"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"market-ticker-service/internal/config"
	"market-ticker-service/internal/messaging/kafka"
	tickergrpc "market-ticker-service/internal/transport/grpc"
	"market-ticker-service/internal/transport/grpc/services"
	"market-ticker-service/internal/worker"
)

// Stop after the first database commit, before the group sees its acknowledgement.
type interruptedConsumer struct {
	*kgo.Client
	cancel context.CancelFunc
}

func (c interruptedConsumer) CommitRecords(context.Context, ...*kgo.Record) error {
	c.cancel()
	return context.Canceled
}

func assertMarketError(t *testing.T, err error, code codes.Code, reason string) {
	t.Helper()
	st := status.Convert(err)
	if st.Code() != code || len(st.Details()) != 1 {
		t.Fatalf("got %v, want %v with %s", err, code, reason)
	}
	info, ok := st.Details()[0].(*errdetails.ErrorInfo)
	if !ok || info.GetDomain() != "market.gridx" || info.GetReason() != reason {
		t.Fatalf("unexpected details %v", st.Details())
	}
}

func TestKafkaToHistory(t *testing.T) {
	store := newStore(t, false)
	cluster, err := kafkacontainer.Run(t.Context(), "confluentinc/cp-kafka:7.7.0", kafkacontainer.WithClusterID("MkU3OEVBNTcwNTJENDM2Qk"))
	if cluster != nil {
		t.Cleanup(func() {
			if err := cluster.Terminate(context.Background()); err != nil {
				t.Error(err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	brokers, err := cluster.Brokers(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.KafkaConfig{Brokers: brokers, TradeExecutedTopic: "trade.executed", ClientID: "ticker", TradeConsumerGroup: store.Group}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	producer, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.TransactionalID("engine"))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	if _, err := kadm.NewClient(producer).CreateTopic(ctx, 4, 1, nil, cfg.TradeExecutedTopic); err != nil {
		t.Fatal(err)
	}
	produce := func(partition int32, seconds, price, wh int64, commit bool) {
		t.Helper()
		data, err := proto.Marshal(&tradev1.TradeExecuted{
			EventId: uuid.NewString(), TradeId: uuid.NewString(), BuyOrderId: uuid.NewString(), SellOrderId: uuid.NewString(),
			BuyerUserId: uuid.NewString(), SellerUserId: uuid.NewString(), ExecutionPrice: price, Quantity: wh,
			ExecutedAt:        &timestamppb.Timestamp{Seconds: 1797761700 + seconds},
			DeliverySlotStart: &timestamppb.Timestamp{Seconds: 1797768000 + int64(partition)*1800},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := producer.BeginTransaction(); err != nil {
			t.Fatal(err)
		}
		if err := producer.ProduceSync(ctx, &kgo.Record{Topic: cfg.TradeExecutedTopic, Partition: partition, Value: data}).FirstErr(); err != nil {
			t.Fatal(err)
		}
		if err := producer.EndTransaction(ctx, kgo.TransactionEndTry(commit)); err != nil {
			t.Fatal(err)
		}
	}
	produce(0, 80, 4800, 500, true)
	produce(0, 90, 9999, 100, false)
	produce(1, 10, 4600, 2000, true)
	produce(2, 280, 4500, 1200, true)
	produce(1, 95, 4600, 150, true)

	first, err := kafka.NewConsumer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	initial := worker.Progress{Admin: kadm.NewClient(first), Topic: cfg.TradeExecutedTopic, Group: store.Group}
	if err := initial.Initialize(ctx, store); err != nil {
		first.CloseAllowingRebalance()
		t.Fatal(err)
	}
	attempt, interrupt := context.WithCancel(ctx)
	worker.Consume(attempt, interruptedConsumer{first, interrupt}, store, nil)
	interrupt()
	first.CloseAllowingRebalance()
	assertCount(t, store, "processed_trades", 1)
	assertCount(t, store, "candles WHERE revision=1", 6)

	consumer, err := kafka.NewConsumer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.CloseAllowingRebalance()
	progress := worker.Progress{Admin: kadm.NewClient(consumer), Topic: cfg.TradeExecutedTopic, Group: store.Group}
	if err := progress.Initialize(ctx, store); err != nil {
		t.Fatal(err)
	}
	server := tickergrpc.New("127.0.0.1:0", nil, tickergrpc.Services{Market: services.NewMarketHandler(store)})
	l, err := server.Listen()
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = server.Serve(l) }()
	defer server.Stop()
	conn, err := grpc.NewClient(l.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	client := marketv1.NewMarketServiceClient(conn)
	query := &marketv1.ListCandlesRequest{Interval: "5m", To: &timestamppb.Timestamp{Seconds: 1797762000}}
	_, err = client.ListCandles(ctx, query)
	assertMarketError(t, err, codes.Unavailable, "TICKER_NOT_READY")
	work, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { worker.Consume(work, consumer, store, nil); close(done) }()
	finalizer := worker.Finalizer{Progress: progress, Store: store, Ready: server.SetReady}
	finished := make(chan struct{})
	go func() { finalizer.Run(work); close(finished) }()
	defer func() { stop(); <-done; <-finished }()
	for {
		reply, err := client.ListCandles(ctx, query)
		if err == nil {
			if len(reply.Candles) != 1 {
				t.Fatalf("unexpected history: %v", reply)
			}
			c := reply.Candles[0]
			if c.Open != 4600 || c.High != 4800 || c.Low != 4500 || c.Close != 4500 || c.VolumeWh != 3700 || c.TradeCount != 3 || !c.IsClosed || c.Revision != 4 {
				t.Fatalf("unexpected candle %v", c)
			}
			break
		}
		if status.Code(err) != codes.Unavailable {
			t.Fatal(err)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
	assertCount(t, store, "trade_quarantine WHERE stage='validation' AND octet_length(payload)>0", 1)
	for reason, invalid := range map[string]*marketv1.ListCandlesRequest{
		"INVALID_CANDLE_LIMIT":    {Interval: "5m", Limit: proto.Int32(0)},
		"INVALID_CANDLE_INTERVAL": {Interval: "1w"},
		"INVALID_CANDLE_RANGE":    {Interval: "1d", From: &timestamppb.Timestamp{Nanos: -1}},
	} {
		_, err := client.ListCandles(ctx, invalid)
		assertMarketError(t, err, codes.InvalidArgument, reason)
	}
	produce(1, 120, 4900, 300, true)
	for {
		reply, err := client.ListCandles(ctx, query)
		if err != nil {
			t.Fatal(err)
		}
		c := reply.Candles[0]
		if c.Revision == 5 {
			if !c.IsClosed || c.High != 4900 || c.VolumeWh != 4000 || c.TradeCount != 4 {
				t.Fatalf("bad correction: %v", c)
			}
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
	assertCount(t, store, "processed_trades", 4)
}
