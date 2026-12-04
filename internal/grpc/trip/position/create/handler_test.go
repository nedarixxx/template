package create_test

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
	grpccreate "github.com/nedarixxx/template/internal/grpc/trip/position/create"
	"github.com/nedarixxx/template/internal/model"
	usecasecreate "github.com/nedarixxx/template/internal/usecase/trip/position/create"
)

type stubAddPosUC struct {
	fn func(ctx context.Context, cmd usecasecreate.Command) (model.TripPosition, error)
}

func (s *stubAddPosUC) Execute(ctx context.Context, cmd usecasecreate.Command) (model.TripPosition, error) {
	return s.fn(ctx, cmd)
}

func TestHandler_AddPosition(t *testing.T) {
	tripID := uuid.New()
	now := time.Now().UTC().Truncate(time.Second)

	t.Run("success", func(t *testing.T) {
		h := grpccreate.New(&stubAddPosUC{
			fn: func(_ context.Context, cmd usecasecreate.Command) (model.TripPosition, error) {
				return model.TripPosition{
					ID:          10,
					TripID:      cmd.TripID,
					Coordinates: cmd.Coordinates,
					RecordedAt:  cmd.RecordedAt,
				}, nil
			},
		})

		resp, err := h.Handle(context.Background(), &tripv1.AddPositionRequest{
			TripId:      tripID.String(),
			Coordinates: &tripv1.Coordinates{Latitude: 55.75, Longitude: 37.61},
			RecordedAt:  timestamppb.New(now),
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if resp.Id != 10 || resp.TripId != tripID.String() {
			t.Fatalf("unexpected resp: %+v", resp)
		}
	})

	t.Run("error mapping", func(t *testing.T) {
		cases := []struct {
			name     string
			req      *tripv1.AddPositionRequest
			ucErr    error
			wantCode codes.Code
		}{
			{name: "nil req", req: nil, wantCode: codes.InvalidArgument},
			{
				name: "missing recorded_at",
				req: &tripv1.AddPositionRequest{
					TripId:      tripID.String(),
					Coordinates: &tripv1.Coordinates{Latitude: 55.75, Longitude: 37.61},
				},
				wantCode: codes.InvalidArgument,
			},
			{
				name: "not found",
				req: &tripv1.AddPositionRequest{
					TripId:      tripID.String(),
					Coordinates: &tripv1.Coordinates{Latitude: 55.75, Longitude: 37.61},
					RecordedAt:  timestamppb.New(now),
				},
				ucErr:    domaintrip.ErrTripNotFound,
				wantCode: codes.NotFound,
			},
			{
				name: "completed",
				req: &tripv1.AddPositionRequest{
					TripId:      tripID.String(),
					Coordinates: &tripv1.Coordinates{Latitude: 55.75, Longitude: 37.61},
					RecordedAt:  timestamppb.New(now),
				},
				ucErr:    domaintrip.ErrTripCompleted,
				wantCode: codes.FailedPrecondition,
			},
			{
				name: "internal",
				req: &tripv1.AddPositionRequest{
					TripId:      tripID.String(),
					Coordinates: &tripv1.Coordinates{Latitude: 55.75, Longitude: 37.61},
					RecordedAt:  timestamppb.New(now),
				},
				ucErr:    errors.New("db"),
				wantCode: codes.Internal,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				h := grpccreate.New(&stubAddPosUC{
					fn: func(context.Context, usecasecreate.Command) (model.TripPosition, error) {
						return model.TripPosition{}, tc.ucErr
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
