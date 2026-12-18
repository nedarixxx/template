package watch

import (
	"context"

	"github.com/google/uuid"

	"github.com/nedarixxx/template/internal/model"
	"github.com/nedarixxx/template/internal/positionstream"
)

type (
	getTripUseCase interface {
		Execute(ctx context.Context, id uuid.UUID) (model.Trip, error)
	}

	streamHub interface {
		Subscribe(tripID uuid.UUID) (*positionstream.Subscriber, error)
		Unsubscribe(sub *positionstream.Subscriber)
	}
)
