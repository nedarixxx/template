package create_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	domaintrip "github.com/nedarixxx/template/internal/domain/trip"
	tripv1 "github.com/nedarixxx/template/internal/generated/trip/v1"
	grpccreate "github.com/nedarixxx/template/internal/grpc/trip/create"
	"github.com/nedarixxx/template/internal/model"
	usecasecreate "github.com/nedarixxx/template/internal/usecase/trip/create"
)

type stubCreateUC struct {
	fn func(ctx context.Context, cmd usecasecreate.Command) (model.Trip, error)
}

func (s *stubCreateUC) Execute(ctx context.Context, cmd usecasecreate.Command) (model.Trip, error) {
	return s.fn(ctx, cmd)
}

func TestHandler_CreateTrip(t *testing.T) {
	userID := uuid.New()
	driverID := uuid.New()

	t.Run("success", func(t *testing.T) {
		tripID := uuid.New()
		now := time.Now().UTC()
		h := grpccreate.New(&stubCreateUC{
			fn: func(_ context.Context, cmd usecasecreate.Command) (model.Trip, error) {
				return model.Trip{
					ID:         tripID,
					UserID:     cmd.UserID,
					DriverID:   cmd.DriverID,
					StartPoint: cmd.StartPoint,
					EndPoint:   cmd.EndPoint,
					Price:      cmd.Price,
					Status:     model.StatusActive,
					StartedAt:  now,
				}, nil
			},
		})

		resp, err := h.Handle(context.Background(), &tripv1.CreateTripRequest{
			UserId:     userID.String(),
			DriverId:   driverID.String(),
			StartPoint: &tripv1.Coordinates{Latitude: 55.75, Longitude: 37.61},
			EndPoint:   &tripv1.Coordinates{Latitude: 55.76, Longitude: 37.62},
			Price:      500,
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if resp.Id != tripID.String() || resp.Status != tripv1.TripStatus_TRIP_STATUS_ACTIVE {
			t.Fatalf("unexpected resp: %+v", resp)
		}
	})

	t.Run("error mapping", func(t *testing.T) {
		cases := []struct {
			name     string
			req      *tripv1.CreateTripRequest
			ucErr    error
			wantCode codes.Code
		}{
			{
				name:     "nil request",
				req:      nil,
				wantCode: codes.InvalidArgument,
			},
			{
				name: "invalid uuid",
				req: &tripv1.CreateTripRequest{
					UserId:     "bad",
					DriverId:   driverID.String(),
					StartPoint: &tripv1.Coordinates{Latitude: 55.75, Longitude: 37.61},
					EndPoint:   &tripv1.Coordinates{Latitude: 55.76, Longitude: 37.62},
				},
				wantCode: codes.InvalidArgument,
			},
			{
				name: "negative price",
				req: &tripv1.CreateTripRequest{
					UserId:     userID.String(),
					DriverId:   driverID.String(),
					StartPoint: &tripv1.Coordinates{Latitude: 55.75, Longitude: 37.61},
					EndPoint:   &tripv1.Coordinates{Latitude: 55.76, Longitude: 37.62},
					Price:      -1,
				},
				wantCode: codes.InvalidArgument,
			},
			{
				name: "driver busy",
				req: &tripv1.CreateTripRequest{
					UserId:     userID.String(),
					DriverId:   driverID.String(),
					StartPoint: &tripv1.Coordinates{Latitude: 55.75, Longitude: 37.61},
					EndPoint:   &tripv1.Coordinates{Latitude: 55.76, Longitude: 37.62},
					Price:      100,
				},
				ucErr:    domaintrip.ErrDriverBusy,
				wantCode: codes.AlreadyExists,
			},
			{
				name: "internal error",
				req: &tripv1.CreateTripRequest{
					UserId:     userID.String(),
					DriverId:   driverID.String(),
					StartPoint: &tripv1.Coordinates{Latitude: 55.75, Longitude: 37.61},
					EndPoint:   &tripv1.Coordinates{Latitude: 55.76, Longitude: 37.62},
					Price:      100,
				},
				ucErr:    errors.New("db failed"),
				wantCode: codes.Internal,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				h := grpccreate.New(&stubCreateUC{
					fn: func(context.Context, usecasecreate.Command) (model.Trip, error) {
						return model.Trip{}, tc.ucErr
					},
				})
				_, err := h.Handle(context.Background(), tc.req)
				if status.Code(err) != tc.wantCode {
					t.Fatalf("expected code %s, got %s (%v)", tc.wantCode, status.Code(err), err)
				}
			})
		}
	})
}
