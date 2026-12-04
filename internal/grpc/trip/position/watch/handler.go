package watch

import (
	"errors"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	domaintrip "github.com/nedarixxx/template/internal/domain/trip"
	tripv1 "github.com/nedarixxx/template/internal/generated/trip/v1"
	"github.com/nedarixxx/template/internal/grpc/domainerror"
	grpctrip "github.com/nedarixxx/template/internal/grpc/trip"
	"github.com/nedarixxx/template/internal/model"
	"github.com/nedarixxx/template/internal/positionstream"
)

type Handler struct {
	getUC getTripUseCase
	hub   streamHub
}

func New(getUC getTripUseCase, hub streamHub) *Handler {
	return &Handler{
		getUC: getUC,
		hub:   hub,
	}
}

func (h *Handler) Handle(req *tripv1.WatchTripPositionsRequest, stream grpc.ServerStreamingServer[tripv1.Position]) error {
	if req == nil {
		return domainerror.ToGRPC(domainerror.ErrInvalidRequest)
	}

	tripID, err := grpctrip.ParseRequiredUUID(req.TripId, "trip_id")
	if err != nil {
		return domainerror.ToGRPC(err)
	}

	sub, err := h.hub.Subscribe(tripID)
	if err != nil {
		if errors.Is(err, positionstream.ErrHubClosed) {
			return status.Error(codes.Unavailable, err.Error())
		}
		return domainerror.ToGRPC(err)
	}
	defer h.hub.Unsubscribe(sub)

	ctx := stream.Context()
	trip, err := h.getUC.Execute(ctx, tripID)
	if err != nil {
		return domainerror.ToGRPC(err)
	}
	if trip.Status != model.StatusActive {
		return domainerror.ToGRPC(domaintrip.ErrTripCompleted)
	}

	for {
		select {
		case <-sub.Done():
			return mapCloseErr(sub.Err())
		default:
		}

		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case <-sub.Done():
			return mapCloseErr(sub.Err())
		case pos := <-sub.Events():
			if err := stream.Send(grpctrip.PositionToProto(pos)); err != nil {
				return err
			}
		}
	}
}

func mapCloseErr(err error) error {
	if errors.Is(err, positionstream.ErrSlowConsumer) {
		return status.Error(codes.ResourceExhausted, err.Error())
	}
	return nil
}
