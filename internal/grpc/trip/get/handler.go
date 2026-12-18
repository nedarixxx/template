package get

import (
	"context"

	tripv1 "github.com/nedarixxx/template/internal/generated/trip/v1"
	"github.com/nedarixxx/template/internal/grpc/domainerror"
	grpctrip "github.com/nedarixxx/template/internal/grpc/trip"
)

type Handler struct {
	useCase useCase
}

func New(uc useCase) *Handler {
	return &Handler{useCase: uc}
}

func (h *Handler) Handle(ctx context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error) {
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

	return grpctrip.TripToProto(trip), nil
}
