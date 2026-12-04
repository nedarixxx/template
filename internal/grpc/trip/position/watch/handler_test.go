package watch_test

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	domaintrip "github.com/nedarixxx/template/internal/domain/trip"
	tripv1 "github.com/nedarixxx/template/internal/generated/trip/v1"
	grpcwatch "github.com/nedarixxx/template/internal/grpc/trip/position/watch"
	"github.com/nedarixxx/template/internal/model"
	"github.com/nedarixxx/template/internal/positionstream"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type stubGetTripUC struct {
	fn func(ctx context.Context, id uuid.UUID) (model.Trip, error)
}

func (s *stubGetTripUC) Execute(ctx context.Context, id uuid.UUID) (model.Trip, error) {
	return s.fn(ctx, id)
}

type testStreamServer struct {
	tripv1.UnimplementedTripServiceServer
	watchHandler *grpcwatch.Handler
}

func (s *testStreamServer) WatchTripPositions(
	req *tripv1.WatchTripPositionsRequest,
	stream grpc.ServerStreamingServer[tripv1.Position],
) error {
	return s.watchHandler.Handle(req, stream)
}

func startTestWatchServer(t *testing.T, uc *stubGetTripUC, hub *positionstream.Hub) tripv1.TripServiceClient {
	t.Helper()

	lis := bufconn.Listen(1024 * 1024)
	srv := grpc.NewServer()
	tripv1.RegisterTripServiceServer(srv, &testStreamServer{
		watchHandler: grpcwatch.New(uc, hub),
	})

	go func() {
		_ = srv.Serve(lis)
	}()

	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("failed to dial bufconn: %v", err)
	}

	t.Cleanup(func() {
		_ = conn.Close()
		srv.Stop()
		_ = lis.Close()
	})

	return tripv1.NewTripServiceClient(conn)
}

func TestWatchTripPositions_ReceiveAndCloseOnFinish(t *testing.T) {
	tripID := uuid.New()
	hub := positionstream.NewHub(8)
	defer hub.CloseAll()

	client := startTestWatchServer(t, &stubGetTripUC{
		fn: func(_ context.Context, id uuid.UUID) (model.Trip, error) {
			return model.Trip{ID: id, Status: model.StatusActive}, nil
		},
	}, hub)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	stream, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: tripID.String()})
	if err != nil {
		t.Fatalf("failed to watch: %v", err)
	}

	time.Sleep(30 * time.Millisecond)

	hub.Publish(model.TripPosition{
		ID:          1,
		TripID:      tripID,
		Coordinates: model.Coordinates{Latitude: 55.75, Longitude: 37.61},
		RecordedAt:  time.Now().UTC(),
	})

	pos, err := stream.Recv()
	if err != nil {
		t.Fatalf("expected position, got err: %v", err)
	}
	if pos.Id != 1 || pos.TripId != tripID.String() {
		t.Fatalf("unexpected position: %+v", pos)
	}

	hub.CloseTrip(tripID)
	_, err = stream.Recv()
	if !errors.Is(err, io.EOF) {
		t.Fatalf("expected io.EOF after finish, got %v", err)
	}
}

type slowMockStream struct {
	grpc.ServerStreamingServer[tripv1.Position]
	ctx     context.Context
	sending chan struct{}
	release chan struct{}
}

func (s *slowMockStream) Context() context.Context {
	return s.ctx
}

func (s *slowMockStream) Send(_ *tripv1.Position) error {
	select {
	case s.sending <- struct{}{}:
	default:
	}
	<-s.release
	return nil
}

func TestWatchTripPositions_SlowClientEvictedWithoutBlockingFast(t *testing.T) {
	tripID := uuid.New()
	hub := positionstream.NewHub(1)
	defer hub.CloseAll()

	uc := &stubGetTripUC{
		fn: func(_ context.Context, id uuid.UUID) (model.Trip, error) {
			return model.Trip{ID: id, Status: model.StatusActive}, nil
		},
	}

	client := startTestWatchServer(t, uc, hub)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	fastStream, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: tripID.String()})
	if err != nil {
		t.Fatalf("failed to open fast stream: %v", err)
	}

	slowHandler := grpcwatch.New(uc, hub)
	slowStream := &slowMockStream{
		ctx:     ctx,
		sending: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	slowErrCh := make(chan error, 1)
	go func() {
		slowErrCh <- slowHandler.Handle(&tripv1.WatchTripPositionsRequest{TripId: tripID.String()}, slowStream)
	}()

	time.Sleep(30 * time.Millisecond)

	hub.Publish(model.TripPosition{ID: 1, TripID: tripID, RecordedAt: time.Now().UTC()})
	<-slowStream.sending

	if got, recvErr := fastStream.Recv(); recvErr != nil || got.Id != 1 {
		t.Fatalf("fast stream expected 1, got %v (err=%v)", got, recvErr)
	}

	hub.Publish(model.TripPosition{ID: 2, TripID: tripID, RecordedAt: time.Now().UTC()})
	if got, recvErr := fastStream.Recv(); recvErr != nil || got.Id != 2 {
		t.Fatalf("fast stream expected 2, got %v (err=%v)", got, recvErr)
	}

	hub.Publish(model.TripPosition{ID: 3, TripID: tripID, RecordedAt: time.Now().UTC()})
	if got, recvErr := fastStream.Recv(); recvErr != nil || got.Id != 3 {
		t.Fatalf("fast stream expected 3, got %v (err=%v)", got, recvErr)
	}

	close(slowStream.release)
	slowErr := <-slowErrCh
	if status.Code(slowErr) != codes.ResourceExhausted {
		t.Fatalf("expected slow stream ResourceExhausted, got %v", slowErr)
	}
}

func TestWatchTripPositions_ValidationAndErrors(t *testing.T) {
	tripID := uuid.New()
	hub := positionstream.NewHub(2)
	defer hub.CloseAll()

	t.Run("not found", func(t *testing.T) {
		client := startTestWatchServer(t, &stubGetTripUC{
			fn: func(context.Context, uuid.UUID) (model.Trip, error) {
				return model.Trip{}, domaintrip.ErrTripNotFound
			},
		}, hub)
		stream, err := client.WatchTripPositions(context.Background(), &tripv1.WatchTripPositionsRequest{TripId: tripID.String()})
		if err != nil {
			t.Fatalf("unexpected dial err: %v", err)
		}
		_, err = stream.Recv()
		if status.Code(err) != codes.NotFound {
			t.Fatalf("expected NotFound, got %s", status.Code(err))
		}
	})

	t.Run("already completed", func(t *testing.T) {
		client := startTestWatchServer(t, &stubGetTripUC{
			fn: func(_ context.Context, id uuid.UUID) (model.Trip, error) {
				return model.Trip{ID: id, Status: model.StatusCompleted}, nil
			},
		}, hub)
		stream, err := client.WatchTripPositions(context.Background(), &tripv1.WatchTripPositionsRequest{TripId: tripID.String()})
		if err != nil {
			t.Fatalf("unexpected dial err: %v", err)
		}
		_, err = stream.Recv()
		if status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("expected FailedPrecondition, got %s", status.Code(err))
		}
	})
}
