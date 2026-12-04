package finish_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/nedarixxx/template/internal/model"
	usecasefinish "github.com/nedarixxx/template/internal/usecase/trip/finish"
)

type stubEventPublisher struct {
	called bool
	trip   model.Trip
	err    error
}

func (s *stubEventPublisher) PublishTripCompleted(_ context.Context, trip model.Trip) error {
	s.called = true
	s.trip = trip
	return s.err
}

type stubClosedNotifier struct {
	closedTripID uuid.UUID
}

func (s *stubClosedNotifier) CloseTrip(tripID uuid.UUID) {
	s.closedTripID = tripID
}

func TestUseCase_Execute_PublishesEventEvenOnBrokerFailureAndClosesStreams(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockRepo := NewMocktripRepository(ctrl)
	mockTx := NewMocktxManager(ctrl)

	tripID := uuid.New()
	mockTx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
		return fn(ctx)
	})
	mockRepo.EXPECT().GetByID(gomock.Any(), tripID).Return(model.Trip{
		ID:        tripID,
		Status:    model.StatusActive,
		StartedAt: time.Now().UTC().Add(-time.Minute),
	}, nil)
	mockRepo.EXPECT().Update(gomock.Any(), gomock.Any()).Return(nil)
	mockRepo.EXPECT().AddStatusHistory(gomock.Any(), gomock.Any()).Return(nil)

	pub := &stubEventPublisher{err: errors.New("kafka down")}
	notifier := &stubClosedNotifier{}

	uc := usecasefinish.New(
		mockRepo,
		mockTx,
		usecasefinish.WithEventPublisher(pub),
		usecasefinish.WithTripClosedNotifier(notifier),
	)

	res, err := uc.Execute(context.Background(), tripID)
	if err != nil {
		t.Fatalf("expected publish error not to fail FinishTrip, got: %v", err)
	}
	if res.Status != model.StatusCompleted {
		t.Fatalf("expected completed status, got %s", res.Status)
	}
	if !pub.called || pub.trip.ID != tripID {
		t.Fatalf("expected publisher to be called with finished trip")
	}
	if notifier.closedTripID != tripID {
		t.Fatalf("expected stream notifier CloseTrip(%s), got %s", tripID, notifier.closedTripID)
	}
}
