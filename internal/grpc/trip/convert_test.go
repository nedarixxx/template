package trip_test

import (
	"testing"
	"time"

	"github.com/google/uuid"

	tripv1 "github.com/nedarixxx/template/internal/generated/trip/v1"
	grpctrip "github.com/nedarixxx/template/internal/grpc/trip"
	"github.com/nedarixxx/template/internal/model"
)

func TestTripConversion_RoundTripAndZeroValues(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Microsecond)
	finished := now.Add(15 * time.Minute)
	lastPos := now.Add(10 * time.Minute)

	orig := model.Trip{
		ID:             uuid.New(),
		UserID:         uuid.New(),
		DriverID:       uuid.New(),
		StartPoint:     model.Coordinates{Latitude: 55.75, Longitude: 37.61},
		EndPoint:       model.Coordinates{Latitude: 55.76, Longitude: 37.62},
		Price:          750,
		Status:         model.StatusCompleted,
		StartedAt:      now,
		FinishedAt:     &finished,
		LastPositionAt: &lastPos,
	}

	pb := grpctrip.TripToProto(orig)
	got, err := grpctrip.ProtoToTrip(pb)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if got.ID != orig.ID || got.UserID != orig.UserID || got.DriverID != orig.DriverID {
		t.Fatalf("ID mismatch: got %+v, want %+v", got, orig)
	}
	if got.Price != orig.Price || got.Status != orig.Status {
		t.Fatalf("price/status mismatch: got %+v, want %+v", got, orig)
	}
	if !got.StartedAt.Equal(orig.StartedAt) {
		t.Fatalf("started_at mismatch: got %v, want %v", got.StartedAt, orig.StartedAt)
	}
	if got.FinishedAt == nil || !got.FinishedAt.Equal(*orig.FinishedAt) {
		t.Fatalf("finished_at mismatch: got %v, want %v", got.FinishedAt, orig.FinishedAt)
	}
	if got.LastPositionAt == nil || !got.LastPositionAt.Equal(*orig.LastPositionAt) {
		t.Fatalf("last_position_at mismatch: got %v, want %v", got.LastPositionAt, orig.LastPositionAt)
	}

	t.Run("zero times and nil pointers", func(t *testing.T) {
		zeroTrip := model.Trip{
			ID:     uuid.New(),
			Status: model.StatusActive,
		}
		zeroPB := grpctrip.TripToProto(zeroTrip)
		if zeroPB.StartedAt != nil || zeroPB.FinishedAt != nil || zeroPB.LastPositionAt != nil {
			t.Fatalf("expected nil timestamps for zero times")
		}
		back, err := grpctrip.ProtoToTrip(zeroPB)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !back.StartedAt.IsZero() || back.FinishedAt != nil || back.LastPositionAt != nil {
			t.Fatalf("expected zero/nil times back, got %+v", back)
		}
	})

	t.Run("nil proto trip", func(t *testing.T) {
		if _, err := grpctrip.ProtoToTrip(nil); err == nil {
			t.Fatalf("expected error on nil proto trip")
		}
	})

	t.Run("nil coordinates", func(t *testing.T) {
		gotCoords := grpctrip.ProtoToCoordinates(nil)
		if gotCoords.Latitude != 0 || gotCoords.Longitude != 0 {
			t.Fatalf("expected zero coordinates on nil, got %+v", gotCoords)
		}
	})

	t.Run("unspecified status", func(t *testing.T) {
		if s := grpctrip.ProtoToStatus(tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED); s != "" {
			t.Fatalf("expected empty status, got %s", s)
		}
		if ps := grpctrip.StatusToProto(""); ps != tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED {
			t.Fatalf("expected unspecified proto status, got %v", ps)
		}
	})
}

func TestPositionConversion_RoundTripAndNil(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Microsecond)
	orig := model.TripPosition{
		ID:          42,
		TripID:      uuid.New(),
		Coordinates: model.Coordinates{Latitude: 59.93, Longitude: 30.31},
		RecordedAt:  now,
	}

	pb := grpctrip.PositionToProto(orig)
	got, err := grpctrip.ProtoToPosition(pb)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.ID != orig.ID || got.TripID != orig.TripID || got.Coordinates != orig.Coordinates || !got.RecordedAt.Equal(orig.RecordedAt) {
		t.Fatalf("mismatch: got %+v, want %+v", got, orig)
	}

	if _, err := grpctrip.ProtoToPosition(nil); err == nil {
		t.Fatalf("expected error on nil proto position")
	}

	zeroPos := grpctrip.PositionToProto(model.TripPosition{TripID: uuid.New()})
	if zeroPos.RecordedAt != nil {
		t.Fatalf("expected nil RecordedAt for zero time")
	}
}
