package trip

import (
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	domaintrip "github.com/nedarixxx/template/internal/domain/trip"
	tripv1 "github.com/nedarixxx/template/internal/generated/trip/v1"
	"github.com/nedarixxx/template/internal/model"
)

func TimeToProto(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t.UTC())
}

func TimePtrToProto(t *time.Time) *timestamppb.Timestamp {
	if t == nil || t.IsZero() {
		return nil
	}
	return timestamppb.New(t.UTC())
}

func ProtoToTime(ts *timestamppb.Timestamp) time.Time {
	if ts == nil {
		return time.Time{}
	}
	t := ts.AsTime()
	if t.IsZero() {
		return time.Time{}
	}
	return t.UTC()
}

func ProtoToTimePtr(ts *timestamppb.Timestamp) *time.Time {
	if ts == nil {
		return nil
	}
	t := ts.AsTime()
	if t.IsZero() {
		return nil
	}
	utc := t.UTC()
	return &utc
}

func CoordinatesToProto(c model.Coordinates) *tripv1.Coordinates {
	return &tripv1.Coordinates{
		Latitude:  c.Latitude,
		Longitude: c.Longitude,
	}
}

func ProtoToCoordinates(c *tripv1.Coordinates) model.Coordinates {
	if c == nil {
		return model.Coordinates{}
	}
	return model.Coordinates{
		Latitude:  c.Latitude,
		Longitude: c.Longitude,
	}
}

func StatusToProto(s model.TripStatus) tripv1.TripStatus {
	switch s {
	case model.StatusActive:
		return tripv1.TripStatus_TRIP_STATUS_ACTIVE
	case model.StatusCompleted:
		return tripv1.TripStatus_TRIP_STATUS_COMPLETED
	default:
		return tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED
	}
}

func ProtoToStatus(s tripv1.TripStatus) model.TripStatus {
	switch s {
	case tripv1.TripStatus_TRIP_STATUS_ACTIVE:
		return model.StatusActive
	case tripv1.TripStatus_TRIP_STATUS_COMPLETED:
		return model.StatusCompleted
	default:
		return ""
	}
}

func TripToProto(t model.Trip) *tripv1.Trip {
	return &tripv1.Trip{
		Id:             t.ID.String(),
		UserId:         t.UserID.String(),
		DriverId:       t.DriverID.String(),
		StartPoint:     CoordinatesToProto(t.StartPoint),
		EndPoint:       CoordinatesToProto(t.EndPoint),
		Price:          t.Price,
		Status:         StatusToProto(t.Status),
		StartedAt:      TimeToProto(t.StartedAt),
		FinishedAt:     TimePtrToProto(t.FinishedAt),
		LastPositionAt: TimePtrToProto(t.LastPositionAt),
	}
}

func ProtoToTrip(p *tripv1.Trip) (model.Trip, error) {
	if p == nil {
		return model.Trip{}, domaintrip.ValidationError{Field: "trip", Message: msgRequired}
	}

	id, err := parseOptionalUUID(p.Id, "id")
	if err != nil {
		return model.Trip{}, err
	}
	userID, err := parseOptionalUUID(p.UserId, "user_id")
	if err != nil {
		return model.Trip{}, err
	}
	driverID, err := parseOptionalUUID(p.DriverId, "driver_id")
	if err != nil {
		return model.Trip{}, err
	}

	start := ProtoToCoordinates(p.StartPoint)
	end := ProtoToCoordinates(p.EndPoint)

	return model.Trip{
		ID:             id,
		UserID:         userID,
		DriverID:       driverID,
		StartPoint:     start,
		EndPoint:       end,
		Price:          p.Price,
		Status:         ProtoToStatus(p.Status),
		StartedAt:      ProtoToTime(p.StartedAt),
		FinishedAt:     ProtoToTimePtr(p.FinishedAt),
		LastPositionAt: ProtoToTimePtr(p.LastPositionAt),
	}, nil
}

func PositionToProto(p model.TripPosition) *tripv1.Position {
	return &tripv1.Position{
		Id:          p.ID,
		TripId:      p.TripID.String(),
		Coordinates: CoordinatesToProto(p.Coordinates),
		RecordedAt:  TimeToProto(p.RecordedAt),
	}
}

func ProtoToPosition(p *tripv1.Position) (model.TripPosition, error) {
	if p == nil {
		return model.TripPosition{}, domaintrip.ValidationError{Field: "position", Message: msgRequired}
	}

	tripID, err := parseOptionalUUID(p.TripId, "trip_id")
	if err != nil {
		return model.TripPosition{}, err
	}
	coords := ProtoToCoordinates(p.Coordinates)

	return model.TripPosition{
		ID:          p.Id,
		TripID:      tripID,
		Coordinates: coords,
		RecordedAt:  ProtoToTime(p.RecordedAt),
	}, nil
}

func parseOptionalUUID(raw, field string) (uuid.UUID, error) {
	if raw == "" {
		return uuid.Nil, nil
	}
	parsed, err := uuid.Parse(raw)
	if err != nil {
		return uuid.Nil, domaintrip.ValidationError{Field: field, Message: "must be a valid UUID"}
	}
	return parsed, nil
}
