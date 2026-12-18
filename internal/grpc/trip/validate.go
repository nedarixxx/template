package trip

import (
	"math"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	domaintrip "github.com/nedarixxx/template/internal/domain/trip"
	tripv1 "github.com/nedarixxx/template/internal/generated/trip/v1"
	"github.com/nedarixxx/template/internal/model"
)

const msgRequired = "required"

func ParseOptionalTimestamp(ts *timestamppb.Timestamp, field string) (time.Time, error) {
	if ts == nil {
		return time.Time{}, nil
	}
	if !ts.IsValid() {
		return time.Time{}, domaintrip.ValidationError{Field: field, Message: "must be a valid timestamp"}
	}
	t := ts.AsTime()
	if t.IsZero() {
		return time.Time{}, nil
	}
	return t.UTC(), nil
}

func ParseRequiredTimestamp(ts *timestamppb.Timestamp, field string) (time.Time, error) {
	if ts == nil {
		return time.Time{}, domaintrip.ValidationError{Field: field, Message: msgRequired}
	}
	if !ts.IsValid() {
		return time.Time{}, domaintrip.ValidationError{Field: field, Message: "must be a valid timestamp"}
	}
	t := ts.AsTime()
	if t.IsZero() {
		return time.Time{}, domaintrip.ValidationError{Field: field, Message: msgRequired}
	}
	return t.UTC(), nil
}

func ParseRequiredUUID(raw, field string) (uuid.UUID, error) {
	if raw == "" {
		return uuid.Nil, domaintrip.ValidationError{Field: field, Message: msgRequired}
	}
	parsed, err := uuid.Parse(raw)
	if err != nil || parsed == uuid.Nil {
		return uuid.Nil, domaintrip.ValidationError{Field: field, Message: "must be a valid non-empty UUID"}
	}
	return parsed, nil
}

func ValidateCoordinates(c *tripv1.Coordinates, field string) (model.Coordinates, error) {
	if c == nil {
		return model.Coordinates{}, domaintrip.ValidationError{Field: field, Message: msgRequired}
	}
	if math.IsNaN(c.Latitude) || math.IsInf(c.Latitude, 0) || c.Latitude < -90 || c.Latitude > 90 {
		return model.Coordinates{}, domaintrip.ValidationError{Field: field + ".latitude", Message: "must be between -90 and 90"}
	}
	if math.IsNaN(c.Longitude) || math.IsInf(c.Longitude, 0) || c.Longitude < -180 || c.Longitude > 180 {
		return model.Coordinates{}, domaintrip.ValidationError{Field: field + ".longitude", Message: "must be between -180 and 180"}
	}
	return model.Coordinates{
		Latitude:  c.Latitude,
		Longitude: c.Longitude,
	}, nil
}
