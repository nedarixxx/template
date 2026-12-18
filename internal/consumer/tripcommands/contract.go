package tripcommands

import (
	"context"

	"github.com/google/uuid"

	"github.com/nedarixxx/template/internal/model"
	usecasecreate "github.com/nedarixxx/template/internal/usecase/trip/create"
)

type (
	inboxRepository interface {
		IsCommandProcessed(ctx context.Context, commandID uuid.UUID) (bool, error)
		MarkCommandProcessed(ctx context.Context, commandID, tripID uuid.UUID) (bool, error)
	}

	txManager interface {
		Do(ctx context.Context, fn func(ctx context.Context) error) error
	}

	tripCreator interface {
		Execute(ctx context.Context, cmd usecasecreate.Command) (model.Trip, error)
	}
)
