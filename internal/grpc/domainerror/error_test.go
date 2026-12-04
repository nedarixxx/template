package domainerror_test

import (
	"errors"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	domaintrip "github.com/nedarixxx/template/internal/domain/trip"
	"github.com/nedarixxx/template/internal/grpc/domainerror"
)

func TestToGRPC(t *testing.T) {
	if err := domainerror.ToGRPC(nil); err != nil {
		t.Fatalf("expected nil, got %v", err)
	}

	cases := []struct {
		name     string
		err      error
		wantCode codes.Code
	}{
		{
			name:     "validation error",
			err:      domaintrip.ValidationError{Field: "price", Message: "must be non-negative"},
			wantCode: codes.InvalidArgument,
		},
		{
			name:     "invalid request",
			err:      domainerror.ErrInvalidRequest,
			wantCode: codes.InvalidArgument,
		},
		{
			name:     "trip not found",
			err:      domaintrip.ErrTripNotFound,
			wantCode: codes.NotFound,
		},
		{
			name:     "trip completed",
			err:      domaintrip.ErrTripCompleted,
			wantCode: codes.FailedPrecondition,
		},
		{
			name:     "driver busy",
			err:      domaintrip.ErrDriverBusy,
			wantCode: codes.AlreadyExists,
		},
		{
			name:     "unknown internal error",
			err:      errors.New("pgx secret connection failure"),
			wantCode: codes.Internal,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			grpcErr := domainerror.ToGRPC(tc.err)
			if got := status.Code(grpcErr); got != tc.wantCode {
				t.Fatalf("expected code %s, got %s", tc.wantCode, got)
			}
			if tc.wantCode == codes.Internal && status.Convert(grpcErr).Message() != "internal error" {
				t.Fatalf("expected generic message for Internal, got %s", status.Convert(grpcErr).Message())
			}
		})
	}
}
