//go:build integration && rollout

package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	tradev1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/trade/v1"
	kafkacontainer "github.com/testcontainers/testcontainers-go/modules/kafka"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"market-ticker-service/internal/domain"
	"market-ticker-service/internal/messaging/kafka"
	"market-ticker-service/internal/store/redis"
)

func TestReleaseDeploymentRollback(t *testing.T) {
	store, _ := newUnmigratedStoreWithContainer(t)
	cache := startRedis(t)

	cluster, err := kafkacontainer.Run(
		t.Context(),
		"confluentinc/cp-kafka:7.7.0",
		kafkacontainer.WithClusterID("MkU3OEVBNTcwNTJENDM2Qk"),
	)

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

	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()

	brokers, err := cluster.Brokers(ctx)
	if err != nil {
		t.Fatal(err)
	}

	const input = "trade.executed.rollout"
	const output = "market-candles.rollout"

	producer, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()

	admin := kadm.NewClient(producer)

	for _, topic := range []string{input, output} {
		if _, err := admin.CreateTopic(ctx, 1, 1, nil, topic); err != nil {
			t.Fatal(err)
		}
	}

	dsn := store.Pool.Config().ConnString()
	name := "ticker-rollout-" + uuid.NewString()

	docker := func(args ...string) string {
		t.Helper()

		body, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
		if err != nil {
			t.Fatalf("Docker command failed: %v\n%s", err, body)
		}

		return strings.TrimSpace(string(body))
	}

	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()

		_ = exec.CommandContext(
			cleanup, "docker", "rm", "-f", name,
		).Run()
	})

	// Reserve three unused loopback listener addresses.
	var addresses []string
	var listeners []net.Listener

	for range 3 {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}

		listeners = append(listeners, listener)
		addresses = append(addresses, listener.Addr().String())
	}

	for _, listener := range listeners {
		if err := listener.Close(); err != nil {
			t.Fatal(err)
		}
	}

	migrate := func(image string) {
		t.Helper()

		t.Log(docker(
			"run", "--rm", "--network", "host",
			"--pull", "never",
			"-e", "POSTGRES_URL="+dsn,
			"--entrypoint", "/migrate",
			image, "up",
		))
	}

	active := false

	start := func(image string) {
		t.Helper()

		if active {
			t.Fatal("attempted overlapping publisher deployments")
		}

		docker(
			"run", "-d",
			"--pull", "never",
			"--network", "host",
			"--name", name,
			"-e", "SERVICE_ENV=rollout-test",
			"-e", "POSTGRES_URL="+dsn,
			"-e", "REDIS_ADDRESS="+cache.Options().Addr,
			"-e", "KAFKA_BROKER="+strings.Join(brokers, ","),
			"-e", "KAFKA_CLIENT_ID=ticker-rollout",
			"-e", "KAFKA_TRADE_EXECUTED_TOPIC="+input,
			"-e", "KAFKA_TRADE_CONSUMER_GROUP="+store.Group,
			"-e", "KAFKA_CANDLE_TOPIC="+output,
			"-e", "GRPC_ADDRESS="+addresses[0],
			"-e", "HEALTH_ADDRESS="+addresses[1],
			"-e", "METRICS_ADDRESS="+addresses[2],
			image,
		)

		active = true
		t.Logf("Started %s", image)
	}

	stop := func() {
		t.Helper()

		started := time.Now()

		docker("stop", "--time", "25", name)

		code := docker("inspect", "--format", "{{.State.ExitCode}}", name)
		if code != "0" {
			t.Fatalf("ticker shutdown exit code %s\n%s", code, docker("logs", name))
		}

		docker("rm", name)

		active = false

		t.Logf("Graceful container shutdown: %s", time.Since(started))
	}

	sql := func(query string) {
		t.Helper()

		if _, err := store.Pool.Exec(ctx, query); err != nil {
			t.Fatal(err)
		}
	}

	// Inject test-only publication failures without affecting ingestion.
	hold := func() {
		t.Helper()

		sql(`
			CREATE OR REPLACE FUNCTION market_data.rollout_hold_outbox()
			RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN
				NEW.next_attempt := now() + interval '1 day';
				RETURN NEW;
			END $$;

			CREATE TRIGGER rollout_hold_outbox
			BEFORE INSERT ON market_data.candle_outbox
			FOR EACH ROW EXECUTE FUNCTION market_data.rollout_hold_outbox();

			CREATE OR REPLACE FUNCTION market_data.rollout_hold_live()
			RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN
				RAISE EXCEPTION 'test-only live acknowledgement failure';
			END $$;

			CREATE TRIGGER rollout_hold_live
			BEFORE DELETE ON market_data.live_pending
			FOR EACH ROW EXECUTE FUNCTION market_data.rollout_hold_live();
		`)
	}

	release := func() {
		t.Helper()

		sql(`
			DROP TRIGGER rollout_hold_outbox ON market_data.candle_outbox;
			DROP TRIGGER rollout_hold_live ON market_data.live_pending;

			UPDATE market_data.candle_outbox
			SET next_attempt=now()
			WHERE published_at IS NULL;
		`)
	}

	count := func(table string) int {
		var n int

		if err := store.Pool.QueryRow(
			ctx, "SELECT count(*) FROM market_data."+table,
		).Scan(&n); err != nil {
			t.Fatal(err)
		}

		return n
	}

	committed := func() int64 {
		offsets, err := admin.FetchOffsetsForTopics(ctx, store.Group, input)
		if err != nil || offsets.Error() != nil {
			return -1
		}

		row, ok := offsets[input][0]
		if !ok {
			return -1
		}

		return row.At
	}

	ready := func() bool {
		conn, err := grpc.NewClient(
			addresses[0],
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
		if err != nil {
			return false
		}
		defer func() { _ = conn.Close() }()

		probe, done := context.WithTimeout(ctx, 500*time.Millisecond)
		defer done()

		reply, err := healthv1.NewHealthClient(conn).Check(
			probe, &healthv1.HealthCheckRequest{},
		)

		return err == nil &&
			reply.Status == healthv1.HealthCheckResponse_SERVING
	}

	waitFor := func(label string, check func() bool) {
		t.Helper()

		deadline := time.Now().Add(45 * time.Second)

		for {
			if check() {
				return
			}

			if ctx.Err() != nil || time.Now().After(deadline) {
				t.Fatalf("timeout waiting for %s\n%s", label, docker("logs", name))
			}

			time.Sleep(200 * time.Millisecond)
		}
	}

	at := time.Now().UTC().Add(-48 * time.Hour).
		Truncate(24 * time.Hour).Add(10*time.Hour + 15*time.Minute)

	produce := func(second, price, quantity int64) {
		t.Helper()

		data, err := proto.Marshal(&tradev1.TradeExecuted{
			EventId:        uuid.NewString(),
			TradeId:        uuid.NewString(),
			BuyOrderId:     uuid.NewString(),
			SellOrderId:    uuid.NewString(),
			BuyerUserId:    uuid.NewString(),
			SellerUserId:   uuid.NewString(),
			ExecutionPrice: price,
			Quantity:       quantity,
			ExecutedAt:     timestamppb.New(at.Add(time.Duration(second) * time.Second)),
		})

		if err != nil {
			t.Fatal(err)
		}

		if err := producer.ProduceSync(ctx, &kgo.Record{
			Topic: input,
			Value: data,
		}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}

	digest := func() string {
		t.Helper()

		var data string

		err := store.Pool.QueryRow(ctx, `
			SELECT jsonb_agg(
				snapshot ORDER BY timeframe, open_time, revision
			)::text
			FROM market_data.candle_outbox
		`).Scan(&data)

		if err != nil {
			t.Fatal(err)
		}

		return data
	}

	drained := func() bool {
		return count("live_pending") == 0 &&
			count("candle_outbox WHERE published_at IS NULL") == 0
	}

	verifyPending := func(offset int64, revision, totalOutbox int) {
		t.Helper()

		assertCount(t, store, "processed_trades", int(offset))
		assertCount(t, store, fmt.Sprintf(
			"input_partitions WHERE next_offset=%d", offset,
		), 1)

		assertCount(t, store, fmt.Sprintf(
			"live_pending WHERE revision=%d", revision,
		), 6)

		assertCount(t, store, "candle_outbox", totalOutbox)
		assertCount(t, store, "candle_outbox WHERE published_at IS NULL", 6)

		if committed() != offset {
			t.Fatal("Kafka checkpoint changed unexpectedly")
		}
	}

	// Phase 1: deploy the previous release and establish pending work.
	migrate(previousRelease)
	hold()

	produce(1, 4600, 2000)
	produce(2, 4800, 500)

	start(previousRelease)

	waitFor("previous release catch-up", func() bool {
		return ready() && committed() == 2 &&
			count("candles WHERE is_closed AND revision=3") == 6
	})

	stop()
	verifyPending(2, 3, 6)

	initial := digest()
	t.Log("Previous release checkpoint and pending publications captured")

	// Phase 2: upgrade the schema and deploy the current release.
	upgradeStarted := time.Now()

	migrate(currentRelease)

	if err := store.CheckSchema(ctx); err != nil {
		t.Fatal(err)
	}

	verifyPending(2, 3, 6)

	if digest() != initial {
		t.Fatal("migration modified original publication snapshots")
	}

	start(currentRelease)

	waitFor("current release ready", ready)
	verifyPending(2, 3, 6)

	release()
	waitFor("current release publication recovery", drained)

	t.Logf("Upgrade and pending-work recovery: %s", time.Since(upgradeStarted))

	// Generate late corrections that remain pending during rollback.
	hold()
	produce(3, 4900, 300)

	waitFor("new release correction checkpoint", func() bool {
		return committed() == 3 &&
			count("candles WHERE revision=4 AND is_closed") == 6
	})

	stop()
	verifyPending(3, 4, 12)

	beforeRollback := digest()

	// Phase 3: roll back the application without downgrading the schema.
	rollbackStarted := time.Now()

	start(previousRelease)

	waitFor("rolled-back release ready", ready)
	verifyPending(3, 4, 12)

	if digest() != beforeRollback {
		t.Fatal("rollback modified queued immutable snapshots")
	}

	release()
	waitFor("rollback publication recovery", drained)

	t.Logf("Rollback and pending-work recovery: %s", time.Since(rollbackStarted))

	// Confirm the old version can still ingest on the expanded schema.
	produce(4, 4500, 1200)

	waitFor("post-rollback ingestion and publication", func() bool {
		return committed() == 4 &&
			count("candles WHERE revision=5 AND is_closed") == 6 &&
			drained()
	})

	assertCount(t, store, "processed_trades", 4)
	assertCount(t, store, "processed_events", 4)
	assertCount(t, store, "trade_quarantine", 0)

	assertCount(t, store, `
		candles WHERE is_closed
		AND open_price=4600 AND high_price=4900
		AND low_price=4500 AND close_price=4500
		AND volume_wh=4000 AND trade_count=4
		AND revision=5
	`, 6)

	assertCount(t, store, "candle_outbox WHERE published_at IS NOT NULL", 18)

	// Compare the Redis snapshots against the durable final aggregates.
	for _, interval := range domain.Intervals() {
		values, err := cache.HVals(ctx, redis.CandlesKey(interval)).Result()
		if err != nil || len(values) != 1 {
			t.Fatalf("incorrect Redis cache for %s: %v", interval, err)
		}

		var actual domain.Snapshot

		if err := json.Unmarshal([]byte(values[0]), &actual); err != nil {
			t.Fatal(err)
		}

		if actual.Revision != 5 ||
			actual.TradeCount != 4 ||
			actual.VolumeWh != 4000 ||
			actual.Open != 4600 ||
			actual.High != 4900 ||
			actual.Low != 4500 ||
			actual.Close != 4500 ||
			!actual.IsClosed {
			t.Fatalf("incorrect Redis snapshot: %+v", actual)
		}
	}

	stop()

	// Verify the migration was not downgraded.
	if err := store.CheckSchema(ctx); err != nil {
		t.Fatal(err)
	}

	assertCount(t, store, "input_partitions WHERE next_offset=4", 1)

	// Build expected Kafka messages from durable outbox snapshots.
	expected := make(map[string][]byte)

	rows, err := store.Pool.Query(ctx, `
		SELECT snapshot FROM market_data.candle_outbox
	`)
	if err != nil {
		t.Fatal(err)
	}

	for rows.Next() {
		var data []byte
		if err := rows.Scan(&data); err != nil {
			rows.Close()
			t.Fatal(err)
		}

		var snapshot domain.Snapshot
		if err := json.Unmarshal(data, &snapshot); err != nil {
			rows.Close()
			t.Fatal(err)
		}

		key, payload, err := kafka.EncodeClosedCandle(snapshot)
		if err != nil {
			rows.Close()
			t.Fatal(err)
		}

		expected[fmt.Sprintf("%s/%d", key, snapshot.Revision)] = payload
	}

	err = rows.Err()
	rows.Close()

	if err != nil {
		t.Fatal(err)
	}

	if len(expected) != 18 {
		t.Fatalf("expected 18 logical revisions, got %d", len(expected))
	}

	ends, err := admin.ListEndOffsets(ctx, output)
	if err != nil || ends.Error() != nil {
		t.Fatal("cannot inspect published output offsets", err)
	}

	end, ok := ends.Lookup(output, 0)
	if !ok || end.Offset < 18 {
		t.Fatal("missing closed candle publications")
	}

	reader, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			output: {0: kgo.NewOffset().AtStart()},
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()

	seen := make(map[string]bool)
	var next int64

	for next < end.Offset {
		fetches := reader.PollRecords(ctx, 32)
		if err := fetches.Err(); err != nil {
			t.Fatal(err)
		}

		for _, record := range fetches.Records() {
			candle, err := kafka.DecodeClosedCandle(record.Key, record.Value)
			if err != nil {
				t.Fatal(err)
			}

			identity := fmt.Sprintf("%s/%d", record.Key, candle.Revision)

			want, ok := expected[identity]

			if !ok || !bytes.Equal(want, record.Value) {
				t.Fatalf("published snapshot mismatch: %s", identity)
			}

			seen[identity] = true
			next = record.Offset + 1
		}
	}

	if len(seen) != len(expected) {
		t.Fatal("missing logical output revisions")
	}

	t.Logf("Verified %d logical Kafka publications", len(seen))
	t.Log("All six Redis snapshots match durable candle aggregates")
	t.Log("Original Kafka group and database preserved")
	t.Log("New migration retained after application rollback")
	t.Log("Zero lost or double-counted trades")
}
