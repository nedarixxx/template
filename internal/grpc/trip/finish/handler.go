package finish

import (
	"context"

	"go.opentelemetry.io/otel/metric"

	tripv1 "github.com/nedarixxx/template/internal/generated/trip/v1"
	"github.com/nedarixxx/template/internal/grpc/domainerror"
	grpctrip "github.com/nedarixxx/template/internal/grpc/trip"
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

func (h *Handler) Handle(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	if req == nil {
		return nil, domainerror.ToGRPC(domainerror.ErrInvalidRequest)
	}

	tripID, err := grpctrip.ParseRequiredUUID(req.TripId, "trip_id")
	if err != nil {
		return nil, domainerror.ToGRPC(err)
	}

	trip, err := h.useCase.Execute(ctx, tripID)
	if err != nil {
		return nil, domainerror.ToGRPC(err)
	}

	if h.counter != nil {
		h.counter.Add(ctx, 1)
	}

	return grpctrip.TripToProto(trip), nil
}
