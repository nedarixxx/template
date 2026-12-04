package create

import (
	"context"

	"go.opentelemetry.io/otel/metric"

	domaintrip "github.com/nedarixxx/template/internal/domain/trip"
	tripv1 "github.com/nedarixxx/template/internal/generated/trip/v1"
	"github.com/nedarixxx/template/internal/grpc/domainerror"
	grpctrip "github.com/nedarixxx/template/internal/grpc/trip"
	usecasecreate "github.com/nedarixxx/template/internal/usecase/trip/create"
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

func (h *Handler) Handle(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	if req == nil {
		return nil, domainerror.ToGRPC(domainerror.ErrInvalidRequest)
	}

	userID, err := grpctrip.ParseRequiredUUID(req.UserId, "user_id")
	if err != nil {
		return nil, domainerror.ToGRPC(err)
	}
	driverID, err := grpctrip.ParseRequiredUUID(req.DriverId, "driver_id")
	if err != nil {
		return nil, domainerror.ToGRPC(err)
	}
	startPoint, err := grpctrip.ValidateCoordinates(req.StartPoint, "start_point")
	if err != nil {
		return nil, domainerror.ToGRPC(err)
	}
	endPoint, err := grpctrip.ValidateCoordinates(req.EndPoint, "end_point")
	if err != nil {
		return nil, domainerror.ToGRPC(err)
	}
	if req.Price < 0 {
		return nil, domainerror.ToGRPC(domaintrip.ValidationError{Field: "price", Message: "must be non-negative"})
	}

	trip, err := h.useCase.Execute(ctx, usecasecreate.Command{
		UserID:     userID,
		DriverID:   driverID,
		StartPoint: startPoint,
		EndPoint:   endPoint,
		Price:      req.Price,
	})
	if err != nil {
		return nil, domainerror.ToGRPC(err)
	}

	if h.counter != nil {
		h.counter.Add(ctx, 1)
	}

	return grpctrip.TripToProto(trip), nil
}
