package create

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/metric"

	domaintrip "github.com/nedarixxx/template/internal/domain/trip"
	tripv1 "github.com/nedarixxx/template/internal/generated/trip/v1"
	"github.com/nedarixxx/template/internal/grpc/domainerror"
	grpctrip "github.com/nedarixxx/template/internal/grpc/trip"
	usecasecreate "github.com/nedarixxx/template/internal/usecase/trip/position/create"
)

type Option func(*Handler)

func WithCounter(c metric.Int64Counter) Option {
	return func(h *Handler) {
		h.counter = c
	}
}

type Handler struct {
	useCase useCase
	counter metric.Int64Counter
}

func New(uc useCase, opts ...Option) *Handler {
	h := &Handler{useCase: uc}
	for _, opt := range opts {
		opt(h)
	}
	return h
}

func (h *Handler) Handle(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	if req == nil {
		return nil, domainerror.ToGRPC(domainerror.ErrInvalidRequest)
	}

	tripID, err := grpctrip.ParseRequiredUUID(req.TripId, "trip_id")
	if err != nil {
		return nil, domainerror.ToGRPC(err)
	}

	coords, err := grpctrip.ValidateCoordinates(req.Coordinates, "coordinates")
	if err != nil {
		return nil, domainerror.ToGRPC(err)
	}

	recordedAt, err := grpctrip.ParseRequiredTimestamp(req.RecordedAt, "recorded_at")
	if err != nil {
		return nil, domainerror.ToGRPC(err)
	}
	if recordedAt.After(time.Now().Add(1 * time.Minute)) {
		return nil, domainerror.ToGRPC(domaintrip.ValidationError{Field: "recorded_at", Message: "cannot be in the future by more than 1 minute"})
	}

	pos, err := h.useCase.Execute(ctx, usecasecreate.Command{
		TripID:      tripID,
		Coordinates: coords,
		RecordedAt:  recordedAt,
	})
	if err != nil {
		return nil, domainerror.ToGRPC(err)
	}

	if h.counter != nil {
		h.counter.Add(ctx, 1)
	}

	return grpctrip.PositionToProto(pos), nil
}
