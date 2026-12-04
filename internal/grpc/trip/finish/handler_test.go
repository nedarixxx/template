package finish_test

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
	grpcfinish "github.com/nedarixxx/template/internal/grpc/trip/finish"
	"github.com/nedarixxx/template/internal/model"
)

type stubFinishUC struct {
	fn func(ctx context.Context, id uuid.UUID) (model.Trip, error)
}

func (s *stubFinishUC) Execute(ctx context.Context, id uuid.UUID) (model.Trip, error) {
	return s.fn(ctx, id)
}

func TestHandler_FinishTrip(t *testing.T) {
	tripID := uuid.New()

	t.Run("success", func(t *testing.T) {
		now := time.Now().UTC()
		h := grpcfinish.New(&stubFinishUC{
			fn: func(_ context.Context, id uuid.UUID) (model.Trip, error) {
				return model.Trip{ID: id, Status: model.StatusCompleted, FinishedAt: &now}, nil
			},
		})
		resp, err := h.Handle(context.Background(), &tripv1.FinishTripRequest{TripId: tripID.String()})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if resp.Status != tripv1.TripStatus_TRIP_STATUS_COMPLETED {
			t.Fatalf("expected completed status, got %v", resp.Status)
		}
	})

	t.Run("error mapping", func(t *testing.T) {
		cases := []struct {
			name     string
			req      *tripv1.FinishTripRequest
			ucErr    error
			wantCode codes.Code
		}{
			{name: "nil req", req: nil, wantCode: codes.InvalidArgument},
			{name: "invalid id", req: &tripv1.FinishTripRequest{TripId: "bad"}, wantCode: codes.InvalidArgument},
			{name: "not found", req: &tripv1.FinishTripRequest{TripId: tripID.String()}, ucErr: domaintrip.ErrTripNotFound, wantCode: codes.NotFound},
			{name: "already completed", req: &tripv1.FinishTripRequest{TripId: tripID.String()}, ucErr: domaintrip.ErrTripCompleted, wantCode: codes.FailedPrecondition},
			{name: "internal", req: &tripv1.FinishTripRequest{TripId: tripID.String()}, ucErr: errors.New("db"), wantCode: codes.Internal},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				h := grpcfinish.New(&stubFinishUC{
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
