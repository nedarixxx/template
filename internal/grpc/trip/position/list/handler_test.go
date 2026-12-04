package list_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	domaintrip "github.com/nedarixxx/template/internal/domain/trip"
	tripv1 "github.com/nedarixxx/template/internal/generated/trip/v1"
	grpclist "github.com/nedarixxx/template/internal/grpc/trip/position/list"
	"github.com/nedarixxx/template/internal/model"
)

type stubListUC struct {
	fn func(ctx context.Context, tripID uuid.UUID) ([]model.TripPosition, error)
}

func (s *stubListUC) Execute(ctx context.Context, tripID uuid.UUID) ([]model.TripPosition, error) {
	return s.fn(ctx, tripID)
}

func TestHandler_ListPositions(t *testing.T) {
	tripID := uuid.New()
	base := time.Now().UTC().Truncate(time.Second)

	t.Run("success with from/to/limit filter", func(t *testing.T) {
		h := grpclist.New(&stubListUC{
			fn: func(context.Context, uuid.UUID) ([]model.TripPosition, error) {
				return []model.TripPosition{
					{ID: 1, TripID: tripID, RecordedAt: base.Add(-10 * time.Minute)},
					{ID: 2, TripID: tripID, RecordedAt: base.Add(-5 * time.Minute)},
					{ID: 3, TripID: tripID, RecordedAt: base.Add(-2 * time.Minute)},
				}, nil
			},
		})

		resp, err := h.Handle(context.Background(), &tripv1.ListPositionsRequest{
			TripId: tripID.String(),
			From:   timestamppb.New(base.Add(-6 * time.Minute)),
			To:     timestamppb.New(base),
			Limit:  1,
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(resp.Positions) != 1 || resp.Positions[0].Id != 2 {
			t.Fatalf("unexpected filtered positions: %+v", resp.Positions)
		}
	})

	t.Run("error mapping", func(t *testing.T) {
		cases := []struct {
			name     string
			req      *tripv1.ListPositionsRequest
			ucErr    error
			wantCode codes.Code
		}{
			{name: "nil req", req: nil, wantCode: codes.InvalidArgument},
			{name: "negative limit", req: &tripv1.ListPositionsRequest{TripId: tripID.String(), Limit: -1}, wantCode: codes.InvalidArgument},
			{
				name: "from after to",
				req: &tripv1.ListPositionsRequest{
					TripId: tripID.String(),
					From:   timestamppb.New(base),
					To:     timestamppb.New(base.Add(-time.Minute)),
				},
				wantCode: codes.InvalidArgument,
			},
			{name: "not found", req: &tripv1.ListPositionsRequest{TripId: tripID.String()}, ucErr: domaintrip.ErrTripNotFound, wantCode: codes.NotFound},
			{name: "internal", req: &tripv1.ListPositionsRequest{TripId: tripID.String()}, ucErr: errors.New("db"), wantCode: codes.Internal},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				h := grpclist.New(&stubListUC{
					fn: func(context.Context, uuid.UUID) ([]model.TripPosition, error) {
						return nil, tc.ucErr
					},
				})
				_, err := h.Handle(context.Background(), tc.req)
				if status.Code(err) != tc.wantCode {
					t.Fatalf("expected %s, got %s", tc.wantCode, status.Code(err))
				}
			})
		}
	})
}
