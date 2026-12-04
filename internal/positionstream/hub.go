package positionstream

import (
	"errors"
	"sync"

	"github.com/google/uuid"

	"github.com/nedarixxx/template/internal/model"
)

var (
	ErrHubClosed      = errors.New("position stream hub closed")
	ErrTripFinished   = errors.New("trip finished")
	ErrSlowConsumer   = errors.New("subscriber buffer full")
	ErrServerShutdown = errors.New("server shutting down")
)

const defaultBufferSize = 16

type Subscriber struct {
	tripID uuid.UUID
	ch     chan model.TripPosition
	done   chan struct{}
	once   sync.Once

	mu  sync.Mutex
	err error
}

func (s *Subscriber) Events() <-chan model.TripPosition {
	return s.ch
}

func (s *Subscriber) Done() <-chan struct{} {
	return s.done
}

func (s *Subscriber) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

func (s *Subscriber) closeWithError(err error) {
	s.once.Do(func() {
		s.mu.Lock()
		s.err = err
		s.mu.Unlock()
		close(s.done)
	})
}

type Hub struct {
	mu      sync.Mutex
	bufSize int
	subs    map[uuid.UUID]map[*Subscriber]struct{}
	closed  bool
}

func NewHub(bufferSize int) *Hub {
	if bufferSize <= 0 {
		bufferSize = defaultBufferSize
	}
	return &Hub{
		bufSize: bufferSize,
		subs:    make(map[uuid.UUID]map[*Subscriber]struct{}),
	}
}

func (h *Hub) Subscribe(tripID uuid.UUID) (*Subscriber, error) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.closed {
		return nil, ErrHubClosed
	}

	sub := &Subscriber{
		tripID: tripID,
		ch:     make(chan model.TripPosition, h.bufSize),
		done:   make(chan struct{}),
	}

	if h.subs[tripID] == nil {
		h.subs[tripID] = make(map[*Subscriber]struct{})
	}
	h.subs[tripID][sub] = struct{}{}

	return sub, nil
}

func (h *Hub) Unsubscribe(sub *Subscriber) {
	if sub == nil {
		return
	}

	h.mu.Lock()
	if tripSubs, ok := h.subs[sub.tripID]; ok {
		delete(tripSubs, sub)
		if len(tripSubs) == 0 {
			delete(h.subs, sub.tripID)
		}
	}
	h.mu.Unlock()

	sub.closeWithError(nil)
}

func (h *Hub) Publish(pos model.TripPosition) {
	h.mu.Lock()
	defer h.mu.Unlock()

	tripSubs, ok := h.subs[pos.TripID]
	if !ok {
		return
	}

	for sub := range tripSubs {
		select {
		case sub.ch <- pos:
		default:
			sub.closeWithError(ErrSlowConsumer)
			delete(tripSubs, sub)
		}
	}
	if len(tripSubs) == 0 {
		delete(h.subs, pos.TripID)
	}
}

func (h *Hub) CloseTrip(tripID uuid.UUID) {
	h.mu.Lock()
	tripSubs, ok := h.subs[tripID]
	if ok {
		delete(h.subs, tripID)
	}
	h.mu.Unlock()

	for sub := range tripSubs {
		sub.closeWithError(ErrTripFinished)
	}
}

func (h *Hub) CloseAll() {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return
	}
	h.closed = true
	allSubs := make([]*Subscriber, 0)
	for _, tripSubs := range h.subs {
		for sub := range tripSubs {
			allSubs = append(allSubs, sub)
		}
	}
	clear(h.subs)
	h.mu.Unlock()

	for _, sub := range allSubs {
		sub.closeWithError(ErrServerShutdown)
	}
}
