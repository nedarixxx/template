package tripcommands_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/nedarixxx/template/internal/consumer/tripcommands"
	domaintrip "github.com/nedarixxx/template/internal/domain/trip"
	"github.com/nedarixxx/template/internal/infra/kafka"
	"github.com/nedarixxx/template/internal/model"
	usecasecreate "github.com/nedarixxx/template/internal/usecase/trip/create"
)

type stubInbox struct {
	processed map[uuid.UUID]uuid.UUID
	checkErr  error
	markErr   error
}

func (s *stubInbox) IsCommandProcessed(_ context.Context, commandID uuid.UUID) (bool, error) {
	if s.checkErr != nil {
		return false, s.checkErr
	}
	_, ok := s.processed[commandID]
	return ok, nil
}

func (s *stubInbox) MarkCommandProcessed(_ context.Context, commandID, tripID uuid.UUID) (bool, error) {
	if s.markErr != nil {
		return false, s.markErr
	}
	if _, exists := s.processed[commandID]; exists {
		return false, nil
	}
	s.processed[commandID] = tripID
	return true, nil
}

type stubTxManager struct{}

func (s *stubTxManager) Do(ctx context.Context, fn func(context.Context) error) error {
	return fn(ctx)
}

type stubCreator struct {
	calls int
	err   error
}

func (s *stubCreator) Execute(_ context.Context, cmd usecasecreate.Command) (model.Trip, error) {
	s.calls++
	if s.err != nil {
		return model.Trip{}, s.err
	}
	return model.Trip{
		ID:       uuid.New(),
		UserID:   cmd.UserID,
		DriverID: cmd.DriverID,
		Price:    cmd.Price,
		Status:   model.StatusActive,
	}, nil
}

func validPayload(t *testing.T, commandID uuid.UUID) []byte {
	t.Helper()
	b, err := json.Marshal(map[string]any{
		"command_id":  commandID.String(),
		"user_id":     uuid.New().String(),
		"driver_id":   uuid.New().String(),
		"start_point": map[string]float64{"latitude": 59.9398, "longitude": 30.3146},
		"end_point":   map[string]float64{"latitude": 59.9290, "longitude": 30.3626},
		"price":       1450,
		"issued_at":   time.Now().UTC().Format(time.RFC3339),
		"extra_field": "ignored_safely",
	})
	if err != nil {
		t.Fatalf("marshal failed: %v", err)
	}
	return b
}

func TestHandler_CreateAndDuplicateIdempotency(t *testing.T) {
	inbox := &stubInbox{processed: make(map[uuid.UUID]uuid.UUID)}
	creator := &stubCreator{}
	h := tripcommands.New(inbox, &stubTxManager{}, creator)

	cmdID := uuid.New()
	payload := validPayload(t, cmdID)

	res, reason, err := h.Handle(context.Background(), payload)
	if err != nil || res != kafka.ResultSuccess || reason != "" {
		t.Fatalf("expected ResultSuccess, got res=%v reason=%q err=%v", res, reason, err)
	}
	if creator.calls != 1 {
		t.Fatalf("expected 1 trip created, got %d", creator.calls)
	}

	res, reason, err = h.Handle(context.Background(), payload)
	if err != nil || res != kafka.ResultDuplicate || reason != "duplicate" {
		t.Fatalf("expected ResultDuplicate, got res=%v reason=%q err=%v", res, reason, err)
	}
	if creator.calls != 1 {
		t.Fatalf("expected no second trip created on duplicate, got %d", creator.calls)
	}
}

func TestHandler_ValidationAndConflictGoToDLQ(t *testing.T) {
	t.Run("invalid json", func(t *testing.T) {
		h := tripcommands.New(&stubInbox{processed: map[uuid.UUID]uuid.UUID{}}, &stubTxManager{}, &stubCreator{})
		res, reason, err := h.Handle(context.Background(), []byte("{not-json"))
		if res != kafka.ResultFailed || reason != "invalid_json" || err == nil {
			t.Fatalf("expected invalid_json failure, got res=%v reason=%q err=%v", res, reason, err)
		}
	})

	t.Run("validation error", func(t *testing.T) {
		h := tripcommands.New(&stubInbox{processed: map[uuid.UUID]uuid.UUID{}}, &stubTxManager{}, &stubCreator{})
		bad, _ := json.Marshal(map[string]any{"command_id": uuid.New().String(), "price": -10})
		res, reason, err := h.Handle(context.Background(), bad)
		if res != kafka.ResultFailed || reason != "validation_error" || err == nil {
			t.Fatalf("expected validation_error failure, got res=%v reason=%q err=%v", res, reason, err)
		}
	})

	t.Run("driver busy with new command goes to DLQ", func(t *testing.T) {
		inbox := &stubInbox{processed: map[uuid.UUID]uuid.UUID{}}
		creator := &stubCreator{err: domaintrip.ErrDriverBusy}
		h := tripcommands.New(inbox, &stubTxManager{}, creator)

		res, reason, err := h.Handle(context.Background(), validPayload(t, uuid.New()))
		if res != kafka.ResultFailed || reason != "driver_busy" || !errors.Is(err, domaintrip.ErrDriverBusy) {
			t.Fatalf("expected driver_busy failure, got res=%v reason=%q err=%v", res, reason, err)
		}
	})
}
