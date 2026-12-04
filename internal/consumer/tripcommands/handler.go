package tripcommands

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric"

	domaintrip "github.com/nedarixxx/template/internal/domain/trip"
	"github.com/nedarixxx/template/internal/infra/kafka"
	"github.com/nedarixxx/template/internal/model"
	usecasecreate "github.com/nedarixxx/template/internal/usecase/trip/create"
)

var errDuplicateCommand = errors.New("duplicate command")

const msgRequiredUUID = "required and must be a valid non-empty UUID"

type coordinatesDTO struct {
	Latitude  *float64 `json:"latitude"`
	Longitude *float64 `json:"longitude"`
}

type createTripCommandDTO struct {
	CommandID  *uuid.UUID      `json:"command_id"`
	UserID     *uuid.UUID      `json:"user_id"`
	DriverID   *uuid.UUID      `json:"driver_id"`
	StartPoint *coordinatesDTO `json:"start_point"`
	EndPoint   *coordinatesDTO `json:"end_point"`
	Price      *int64          `json:"price"`
	IssuedAt   *time.Time      `json:"issued_at"`
}

type Option func(*Handler)

func WithCreatedCounter(c metric.Int64Counter) Option {
	return func(h *Handler) {
		h.createdCounter = c
	}
}

type Handler struct {
	inbox          inboxRepository
	txManager      txManager
	creator        tripCreator
	createdCounter metric.Int64Counter
}

func New(inbox inboxRepository, tx txManager, creator tripCreator, opts ...Option) *Handler {
	h := &Handler{
		inbox:     inbox,
		txManager: tx,
		creator:   creator,
	}
	for _, opt := range opts {
		opt(h)
	}
	return h
}

func (h *Handler) Handle(ctx context.Context, payload []byte) (kafka.ProcessResult, string, error) {
	var dto createTripCommandDTO
	if err := json.Unmarshal(payload, &dto); err != nil {
		return kafka.ResultFailed, "invalid_json", err
	}

	if err := validateCommand(&dto); err != nil {
		return kafka.ResultFailed, "validation_error", err
	}

	cmd := usecasecreate.Command{
		UserID:   *dto.UserID,
		DriverID: *dto.DriverID,
		StartPoint: model.Coordinates{
			Latitude:  *dto.StartPoint.Latitude,
			Longitude: *dto.StartPoint.Longitude,
		},
		EndPoint: model.Coordinates{
			Latitude:  *dto.EndPoint.Latitude,
			Longitude: *dto.EndPoint.Longitude,
		},
		Price: *dto.Price,
	}
	commandID := *dto.CommandID

	err := h.txManager.Do(ctx, func(txCtx context.Context) error {
		processed, err := h.inbox.IsCommandProcessed(txCtx, commandID)
		if err != nil {
			return err
		}
		if processed {
			return errDuplicateCommand
		}

		trip, err := h.creator.Execute(txCtx, cmd)
		if err != nil {
			return err
		}

		inserted, err := h.inbox.MarkCommandProcessed(txCtx, commandID, trip.ID)
		if err != nil {
			return err
		}
		if !inserted {
			return errDuplicateCommand
		}
		return nil
	})

	if errors.Is(err, errDuplicateCommand) {
		return kafka.ResultDuplicate, "duplicate", nil
	}
	if errors.Is(err, domaintrip.ErrDriverBusy) {
		processed, checkErr := h.inbox.IsCommandProcessed(ctx, commandID)
		if checkErr == nil && processed {
			return kafka.ResultDuplicate, "duplicate", nil
		}
		return kafka.ResultFailed, "driver_busy", err
	}
	if err != nil {
		return kafka.ResultFailed, "processing_error", err
	}

	if h.createdCounter != nil {
		h.createdCounter.Add(ctx, 1)
	}

	return kafka.ResultSuccess, "", nil
}

func validateCoordinates(p *coordinatesDTO, field string) error {
	if p == nil || p.Latitude == nil || p.Longitude == nil {
		return domaintrip.ValidationError{Field: field, Message: "latitude and longitude are required"}
	}
	if math.IsNaN(*p.Latitude) || math.IsInf(*p.Latitude, 0) || *p.Latitude < -90 || *p.Latitude > 90 {
		return domaintrip.ValidationError{Field: field + ".latitude", Message: "must be between -90 and 90"}
	}
	if math.IsNaN(*p.Longitude) || math.IsInf(*p.Longitude, 0) || *p.Longitude < -180 || *p.Longitude > 180 {
		return domaintrip.ValidationError{Field: field + ".longitude", Message: "must be between -180 and 180"}
	}
	return nil
}

func validateCommand(dto *createTripCommandDTO) error {
	if dto.CommandID == nil || *dto.CommandID == uuid.Nil {
		return domaintrip.ValidationError{Field: "command_id", Message: msgRequiredUUID}
	}
	if dto.UserID == nil || *dto.UserID == uuid.Nil {
		return domaintrip.ValidationError{Field: "user_id", Message: msgRequiredUUID}
	}
	if dto.DriverID == nil || *dto.DriverID == uuid.Nil {
		return domaintrip.ValidationError{Field: "driver_id", Message: msgRequiredUUID}
	}
	if err := validateCoordinates(dto.StartPoint, "start_point"); err != nil {
		return err
	}
	if err := validateCoordinates(dto.EndPoint, "end_point"); err != nil {
		return err
	}
	if dto.Price == nil || *dto.Price < 0 {
		return domaintrip.ValidationError{Field: "price", Message: "must be non-negative"}
	}
	if dto.IssuedAt == nil || dto.IssuedAt.IsZero() {
		return domaintrip.ValidationError{Field: "issued_at", Message: "required"}
	}
	return nil
}
