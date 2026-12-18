package watch

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	domaintrip "github.com/nedarixxx/template/internal/domain/trip"
	tripv1 "github.com/nedarixxx/template/internal/generated/trip/v1"
	"github.com/nedarixxx/template/internal/grpc/domainerror"
	grpctrip "github.com/nedarixxx/template/internal/grpc/trip"
	"github.com/nedarixxx/template/internal/model"
	"github.com/nedarixxx/template/internal/positionstream"
)

const (
	finishDrainTimeout     = 100 * time.Millisecond
	tripFinishDrainTimeout = 2 * time.Second
)

type Handler struct {
	getUC getTripUseCase
	hub   streamHub
}

func New(getUC getTripUseCase, hub streamHub) *Handler {
	return &Handler{
		getUC: getUC,
		hub:   hub,
	}
}

type streamSender struct {
	reqCh  chan *tripv1.Position
	resCh  chan error
	stopCh chan struct{}
	doneCh chan struct{}
}

func newStreamSender(stream grpc.ServerStreamingServer[tripv1.Position]) *streamSender {
	s := &streamSender{
		reqCh:  make(chan *tripv1.Position),
		resCh:  make(chan error, 1),
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}
	go func() {
		defer close(s.doneCh)
		for {
			select {
			case <-s.stopCh:
				return
			case msg := <-s.reqCh:
				err := stream.Send(msg)
				s.resCh <- err
				if err != nil {
					return
				}
			}
		}
	}()
	return s
}

func (s *streamSender) finish(ctx context.Context, retErr error, waitSend bool) error {
	close(s.stopCh)
	if waitSend {
		timer := time.NewTimer(finishDrainTimeout)
		defer timer.Stop()
		select {
		case <-s.doneCh:
		case <-ctx.Done():
		case <-timer.C:
		}
	}
	return retErr
}

func (s *streamSender) sendDirect(ctx context.Context, msg *tripv1.Position) error {
	select {
	case s.reqCh <- msg:
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	}

	select {
	case sendErr := <-s.resCh:
		return sendErr
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	}
}

func (s *streamSender) drainOnClose(ctx context.Context, sub *positionstream.Subscriber, closeErr error) error {
	if errors.Is(closeErr, positionstream.ErrSlowConsumer) {
		return s.finish(ctx, status.Error(codes.ResourceExhausted, closeErr.Error()), false)
	}
	if !errors.Is(closeErr, positionstream.ErrTripFinished) {
		return s.finish(ctx, nil, true)
	}

	drainCtx, cancel := context.WithTimeout(ctx, tripFinishDrainTimeout)
	defer cancel()

	for {
		select {
		case pos := <-sub.Events():
			if err := s.sendDirect(drainCtx, grpctrip.PositionToProto(pos)); err != nil {
				if ctx.Err() != nil {
					return s.finish(ctx, status.FromContextError(ctx.Err()).Err(), false)
				}
				if drainCtx.Err() != nil {
					return s.finish(ctx, nil, false)
				}
				return s.finish(ctx, err, false)
			}
		default:
			return s.finish(ctx, nil, true)
		}
	}
}

func (s *streamSender) handleCloseWhileSending(ctx context.Context, sub *positionstream.Subscriber) error {
	closeErr := sub.Err()
	if errors.Is(closeErr, positionstream.ErrSlowConsumer) {
		return s.finish(ctx, status.Error(codes.ResourceExhausted, closeErr.Error()), false)
	}
	if !errors.Is(closeErr, positionstream.ErrTripFinished) {
		return s.finish(ctx, nil, true)
	}

	drainCtx, cancel := context.WithTimeout(ctx, tripFinishDrainTimeout)
	defer cancel()

	select {
	case sendErr := <-s.resCh:
		if sendErr != nil {
			return s.finish(ctx, sendErr, false)
		}
	case <-ctx.Done():
		return s.finish(ctx, status.FromContextError(ctx.Err()).Err(), false)
	case <-drainCtx.Done():
		return s.finish(ctx, nil, false)
	}
	return s.drainOnClose(ctx, sub, closeErr)
}

func (h *Handler) Handle(req *tripv1.WatchTripPositionsRequest, stream grpc.ServerStreamingServer[tripv1.Position]) error {
	if req == nil {
		return domainerror.ToGRPC(domainerror.ErrInvalidRequest)
	}

	tripID, err := grpctrip.ParseRequiredUUID(req.TripId, "trip_id")
	if err != nil {
		return domainerror.ToGRPC(err)
	}

	sub, err := h.hub.Subscribe(tripID)
	if err != nil {
		if errors.Is(err, positionstream.ErrHubClosed) {
			return status.Error(codes.Unavailable, err.Error())
		}
		return domainerror.ToGRPC(err)
	}
	defer h.hub.Unsubscribe(sub)

	ctx := stream.Context()
	trip, err := h.getUC.Execute(ctx, tripID)
	if err != nil {
		return domainerror.ToGRPC(err)
	}
	if trip.Status != model.StatusActive {
		return domainerror.ToGRPC(domaintrip.ErrTripCompleted)
	}

	sender := newStreamSender(stream)

	for {
		select {
		case <-sub.Done():
			return sender.drainOnClose(ctx, sub, sub.Err())
		default:
		}

		select {
		case <-ctx.Done():
			return sender.finish(ctx, status.FromContextError(ctx.Err()).Err(), false)
		case <-sub.Done():
			return sender.drainOnClose(ctx, sub, sub.Err())
		case pos := <-sub.Events():
			msg := grpctrip.PositionToProto(pos)
			select {
			case sender.reqCh <- msg:
			case <-ctx.Done():
				return sender.finish(ctx, status.FromContextError(ctx.Err()).Err(), false)
			}

			select {
			case sendErr := <-sender.resCh:
				if sendErr != nil {
					return sender.finish(ctx, sendErr, false)
				}
			case <-ctx.Done():
				return sender.finish(ctx, status.FromContextError(ctx.Err()).Err(), false)
			case <-sub.Done():
				return sender.handleCloseWhileSending(ctx, sub)
			}
		}
	}
}
