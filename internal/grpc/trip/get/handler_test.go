package get_test

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	domaintrip "github.com/nedarixxx/template/internal/domain/trip"
	tripv1 "github.com/nedarixxx/template/internal/generated/trip/v1"
	grpcget "github.com/nedarixxx/template/internal/grpc/trip/get"
	"github.com/nedarixxx/template/internal/model"
)

type stubGetUC struct {
	fn func(ctx context.Context, id uuid.UUID) (model.Trip, error)
}

func (s *stubGetUC) Execute(ctx context.Context, id uuid.UUID) (model.Trip, error) {
	return s.fn(ctx, id)
}

func TestHandler_GetTrip(t *testing.T) {
	tripID := uuid.New()

	t.Run("success", func(t *testing.T) {
		h := grpcget.New(&stubGetUC{
			fn: func(_ context.Context, id uuid.UUID) (model.Trip, error) {
				return model.Trip{ID: id, Status: model.StatusActive}, nil
			},
		})
		resp, err := h.Handle(context.Background(), &tripv1.GetTripRequest{TripId: tripID.String()})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if resp.Id != tripID.String() {
			t.Fatalf("expected trip_id %s, got %s", tripID, resp.Id)
		}
	})

	t.Run("error mapping", func(t *testing.T) {
		cases := []struct {
			name     string
			req      *tripv1.GetTripRequest
			ucErr    error
			wantCode codes.Code
		}{
			{name: "nil req", req: nil, wantCode: codes.InvalidArgument},
			{name: "invalid id", req: &tripv1.GetTripRequest{TripId: "bad"}, wantCode: codes.InvalidArgument},
			{name: "not found", req: &tripv1.GetTripRequest{TripId: tripID.String()}, ucErr: domaintrip.ErrTripNotFound, wantCode: codes.NotFound},
			{name: "internal", req: &tripv1.GetTripRequest{TripId: tripID.String()}, ucErr: errors.New("db"), wantCode: codes.Internal},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				h := grpcget.New(&stubGetUC{
					fn: func(context.Context, uuid.UUID) (model.Trip, error) {
						return model.Trip{}, tc.ucErr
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
