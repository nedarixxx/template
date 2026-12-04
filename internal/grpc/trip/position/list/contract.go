package list

import (
	"context"

	"github.com/google/uuid"

	"github.com/nedarixxx/template/internal/model"
)

type useCase interface {
	Execute(ctx context.Context, tripID uuid.UUID) ([]model.TripPosition, error)
}
