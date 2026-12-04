package domainerror

import (
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	domaintrip "github.com/nedarixxx/template/internal/domain/trip"
)

var ErrInvalidRequest = errors.New("invalid request")

func ToGRPC(err error) error {
	if err == nil {
		return nil
	}

	var validationErr domaintrip.ValidationError
	switch {
	case errors.As(err, &validationErr):
		return status.Error(codes.InvalidArgument, validationErr.Error())
	case errors.Is(err, ErrInvalidRequest):
		return status.Error(codes.InvalidArgument, ErrInvalidRequest.Error())
	case errors.Is(err, domaintrip.ErrTripNotFound):
		return status.Error(codes.NotFound, domaintrip.ErrTripNotFound.Error())
	case errors.Is(err, domaintrip.ErrTripCompleted):
		return status.Error(codes.FailedPrecondition, domaintrip.ErrTripCompleted.Error())
	case errors.Is(err, domaintrip.ErrDriverBusy):
		return status.Error(codes.AlreadyExists, domaintrip.ErrDriverBusy.Error())
	default:
		return status.Error(codes.Internal, "internal error")
	}
}
