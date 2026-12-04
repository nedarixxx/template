package positionstream_test

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/goleak"

	"github.com/nedarixxx/template/internal/model"
	"github.com/nedarixxx/template/internal/positionstream"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestHub_MultipleSubscribersReceivePositions(t *testing.T) {
	hub := positionstream.NewHub(4)
	defer hub.CloseAll()

	tripID := uuid.New()
	sub1, err := hub.Subscribe(tripID)
	if err != nil {
		t.Fatalf("unexpected subscribe err: %v", err)
	}
	defer hub.Unsubscribe(sub1)

	sub2, err := hub.Subscribe(tripID)
	if err != nil {
		t.Fatalf("unexpected subscribe err: %v", err)
	}
	defer hub.Unsubscribe(sub2)

	pos := model.TripPosition{
		ID:          1,
		TripID:      tripID,
		Coordinates: model.Coordinates{Latitude: 55.75, Longitude: 37.61},
		RecordedAt:  time.Now().UTC(),
	}
	hub.Publish(pos)

	for _, sub := range []*positionstream.Subscriber{sub1, sub2} {
		select {
		case got := <-sub.Events():
			if got.ID != pos.ID || got.TripID != tripID {
				t.Fatalf("unexpected position: %+v", got)
			}
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for position")
		}
	}
}

func TestHub_SlowSubscriberEvictedWithoutBlockingOthers(t *testing.T) {
	hub := positionstream.NewHub(2)
	defer hub.CloseAll()

	tripID := uuid.New()
	slowSub, err := hub.Subscribe(tripID)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	fastSub, err := hub.Subscribe(tripID)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	defer hub.Unsubscribe(fastSub)

	for i := int64(1); i <= 3; i++ {
		hub.Publish(model.TripPosition{
			ID:     i,
			TripID: tripID,
		})
		if i <= 2 {
			<-fastSub.Events()
		}
	}

	select {
	case <-slowSub.Done():
		if !errors.Is(slowSub.Err(), positionstream.ErrSlowConsumer) {
			t.Fatalf("expected ErrSlowConsumer, got %v", slowSub.Err())
		}
	case <-time.After(time.Second):
		t.Fatalf("expected slow subscriber to be closed")
	}

	select {
	case got := <-fastSub.Events():
		if got.ID != 3 {
			t.Fatalf("expected fast subscriber to receive item 3, got %d", got.ID)
		}
	case <-time.After(time.Second):
		t.Fatalf("expected fast subscriber not to be blocked")
	}
}

func TestHub_CloseTripAndCloseAll(t *testing.T) {
	hub := positionstream.NewHub(2)
	tripID := uuid.New()

	sub, err := hub.Subscribe(tripID)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}

	hub.CloseTrip(tripID)
	select {
	case <-sub.Done():
		if !errors.Is(sub.Err(), positionstream.ErrTripFinished) {
			t.Fatalf("expected ErrTripFinished, got %v", sub.Err())
		}
	case <-time.After(time.Second):
		t.Fatalf("expected subscriber to close on CloseTrip")
	}

	hub.CloseAll()
	if _, err := hub.Subscribe(uuid.New()); !errors.Is(err, positionstream.ErrHubClosed) {
		t.Fatalf("expected ErrHubClosed after CloseAll, got %v", err)
	}
}
