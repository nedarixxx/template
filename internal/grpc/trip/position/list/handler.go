package list

import (
	"context"
	"time"

	domaintrip "github.com/nedarixxx/template/internal/domain/trip"
	tripv1 "github.com/nedarixxx/template/internal/generated/trip/v1"
	"github.com/nedarixxx/template/internal/grpc/domainerror"
	grpctrip "github.com/nedarixxx/template/internal/grpc/trip"
	"github.com/nedarixxx/template/internal/model"
)

type Handler struct {
	useCase useCase
}

func New(uc useCase) *Handler {
	return &Handler{useCase: uc}
}

func (h *Handler) Handle(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	if req == nil {
		return nil, domainerror.ToGRPC(domainerror.ErrInvalidRequest)
	}

	tripID, err := grpctrip.ParseRequiredUUID(req.TripId, "trip_id")
	if err != nil {
		return nil, domainerror.ToGRPC(err)
	}

	if req.Limit < 0 {
		return nil, domainerror.ToGRPC(domaintrip.ValidationError{Field: "limit", Message: "must be non-negative"})
	}

	from, err := grpctrip.ParseOptionalTimestamp(req.From, "from")
	if err != nil {
		return nil, domainerror.ToGRPC(err)
	}
	to, err := grpctrip.ParseOptionalTimestamp(req.To, "to")
	if err != nil {
		return nil, domainerror.ToGRPC(err)
	}
	if !from.IsZero() && !to.IsZero() && from.After(to) {
		return nil, domainerror.ToGRPC(domaintrip.ValidationError{Field: "from", Message: "must be before or equal to to"})
	}

	positions, err := h.useCase.Execute(ctx, tripID)
	if err != nil {
		return nil, domainerror.ToGRPC(err)
	}

	filtered := filterPositions(positions, from, to, int(req.Limit))
	out := make([]*tripv1.Position, 0, len(filtered))
	for _, pos := range filtered {
		out = append(out, grpctrip.PositionToProto(pos))
	}

	return &tripv1.ListPositionsResponse{Positions: out}, nil
}

func filterPositions(positions []model.TripPosition, from, to time.Time, limit int) []model.TripPosition {
	res := make([]model.TripPosition, 0, len(positions))
	for _, p := range positions {
		if !from.IsZero() && p.RecordedAt.Before(from) {
			continue
		}
		if !to.IsZero() && p.RecordedAt.After(to) {
			continue
		}
		res = append(res, p)
		if limit > 0 && len(res) >= limit {
			break
		}
	}
	return res
}
