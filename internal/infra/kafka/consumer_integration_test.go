//go:build integration

package kafka_test

import (
	"context"
	"encoding/json"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/nedarixxx/template/internal/consumer/tripcommands"
	"github.com/nedarixxx/template/internal/infra/kafka"
	"github.com/nedarixxx/template/internal/infra/postgres/transaction"
	repoTrip "github.com/nedarixxx/template/internal/repository/trip"
	createUC "github.com/nedarixxx/template/internal/usecase/trip/create"
)

func getIntegrationDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		u := url.URL{
			Scheme:   "postgres",
			User:     url.UserPassword("tripgo", "tripgo"),
			Host:     "localhost:24032",
			Path:     "tripgo",
			RawQuery: "sslmode=disable",
		}
		dbURL = u.String()
	}
	pool, err := pgxpool.New(context.Background(), dbURL)
	if err != nil {
		t.Fatalf("connect db failed: %v", err)
	}
	return pool
}

func getIntegrationBrokers() []string {
	raw := os.Getenv("BROKER_BROKERS")
	if raw == "" {
		return []string{"localhost:24092"}
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func TestConsumer_Integration_CreateDuplicateAndDLQ(t *testing.T) {
	pool := getIntegrationDB(t)
	defer pool.Close()

	brokers := getIntegrationBrokers()
	group := "trip-service-it-" + uuid.New().String()

	repo := repoTrip.New(pool)
	txManager := transaction.NewManager(pool)
	creator := createUC.New(repo, txManager)
	cmdHandler := tripcommands.New(repo, txManager, creator)

	consumer, err := kafka.NewConsumer(
		kafka.ConsumerConfig{
			Brokers:  brokers,
			Topic:    testCommandsTopic,
			DLQTopic: "trip.commands.v1.dlq",
			Group:    group,
		},
		cmdHandler.Handle,
	)
	if err != nil {
		t.Fatalf("new consumer failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	consumer.Start(ctx)
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		consumer.Stop(stopCtx)
	}()

	prodCl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatalf("new producer client failed: %v", err)
	}
	defer prodCl.Close()

	dlqReader, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumeTopics("trip.commands.v1.dlq"),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()),
	)
	if err != nil {
		t.Fatalf("new dlq reader failed: %v", err)
	}
	defer dlqReader.Close()

	cmdID := uuid.New()
	driverID := uuid.New()
	userID := uuid.New()

	payload, _ := json.Marshal(map[string]any{
		"command_id":  cmdID.String(),
		"user_id":     userID.String(),
		"driver_id":   driverID.String(),
		"start_point": map[string]float64{"latitude": 59.93, "longitude": 30.31},
		"end_point":   map[string]float64{"latitude": 59.94, "longitude": 30.36},
		"price":       999,
		"issued_at":   time.Now().UTC().Format(time.RFC3339),
	})

	badMarker := "bad-" + uuid.New().String()

	pubCtx, pubCancel := context.WithTimeout(ctx, 10*time.Second)
	defer pubCancel()

	if err := prodCl.ProduceSync(pubCtx,
		&kgo.Record{Topic: testCommandsTopic, Key: []byte(driverID.String()), Value: payload},
		&kgo.Record{Topic: testCommandsTopic, Key: []byte(driverID.String()), Value: payload},
		&kgo.Record{Topic: testCommandsTopic, Key: []byte(driverID.String()), Value: []byte("{corrupt:" + badMarker)},
	).FirstErr(); err != nil {
		t.Fatalf("produce failed: %v", err)
	}

	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		ok, checkErr := repo.IsCommandProcessed(ctx, cmdID)
		if checkErr == nil && ok {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}

	processed, err := repo.IsCommandProcessed(ctx, cmdID)
	if err != nil || !processed {
		t.Fatalf("expected command %s to be processed in DB (err=%v)", cmdID, err)
	}

	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM trips WHERE driver_id = $1", driverID).Scan(&count); err != nil {
		t.Fatalf("query trips count failed: %v", err)
	}
	if count != 1 {
		t.Fatalf("expected exactly 1 trip for duplicate command delivery, got %d", count)
	}

	var foundDLQ bool
	dlqCtx, dlqCancel := context.WithTimeout(ctx, 15*time.Second)
	defer dlqCancel()
	for !foundDLQ && dlqCtx.Err() == nil {
		fetches := dlqReader.PollFetches(dlqCtx)
		fetches.EachRecord(func(r *kgo.Record) {
			if strings.Contains(string(r.Value), badMarker) {
				foundDLQ = true
			}
		})
	}
	if !foundDLQ {
		t.Fatalf("expected corrupt message %s to arrive in DLQ", badMarker)
	}
}
