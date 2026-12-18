package watch_test

import (
	"context"
	"errors"
	"io"
	"net"
	"sync/atomic"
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
	defer close(slowStream.release)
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

	select {
	case slowErr := <-slowErrCh:
		if status.Code(slowErr) != codes.ResourceExhausted {
			t.Fatalf("expected slow stream ResourceExhausted, got %v", slowErr)
		}
	case <-time.After(time.Second):
		t.Fatalf("expected slow handler to terminate while Send is still blocked")
	}
}

type trackingStreamServer struct {
	tripv1.UnimplementedTripServiceServer
	watchHandler *grpcwatch.Handler
	doneCh       chan error
}

func (s *trackingStreamServer) WatchTripPositions(
	req *tripv1.WatchTripPositionsRequest,
	stream grpc.ServerStreamingServer[tripv1.Position],
) error {
	err := s.watchHandler.Handle(req, stream)
	s.doneCh <- err
	return err
}

func TestWatchTripPositions_SlowTCPClientTerminatesRPCWithoutReading(t *testing.T) {
	tripID := uuid.New()
	hub := positionstream.NewHub(64)
	defer hub.CloseAll()

	uc := &stubGetTripUC{
		fn: func(_ context.Context, id uuid.UUID) (model.Trip, error) {
			return model.Trip{ID: id, Status: model.StatusActive}, nil
		},
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen failed: %v", err)
	}

	srv := grpc.NewServer(grpc.InitialWindowSize(65535), grpc.InitialConnWindowSize(65535))
	doneCh := make(chan error, 2)
	tripv1.RegisterTripServiceServer(srv, &trackingStreamServer{
		watchHandler: grpcwatch.New(uc, hub),
		doneCh:       doneCh,
	})

	go func() {
		_ = srv.Serve(lis)
	}()

	dial := func() (*grpc.ClientConn, tripv1.TripServiceClient) {
		conn, dialErr := grpc.NewClient(
			lis.Addr().String(),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithInitialWindowSize(65535),
			grpc.WithInitialConnWindowSize(65535),
		)
		if dialErr != nil {
			t.Fatalf("dial failed: %v", dialErr)
		}
		return conn, tripv1.NewTripServiceClient(conn)
	}

	fastConn, fastClient := dial()
	slowConn, slowClient := dial()
	t.Cleanup(func() {
		_ = fastConn.Close()
		_ = slowConn.Close()
		srv.Stop()
		_ = lis.Close()
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	fastStream, err := fastClient.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: tripID.String()})
	if err != nil {
		t.Fatalf("fast watch failed: %v", err)
	}
	slowStream, err := slowClient.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: tripID.String()})
	if err != nil {
		t.Fatalf("slow watch failed: %v", err)
	}
	_ = slowStream

	time.Sleep(50 * time.Millisecond)

	const total = 2100
	var fastReceived atomic.Int64
	fastDone := make(chan error, 1)
	go func() {
		for i := int64(1); i <= total; i++ {
			pos, recvErr := fastStream.Recv()
			if recvErr != nil {
				fastDone <- recvErr
				return
			}
			if pos.Id != i {
				fastDone <- errors.New("out of order position")
				return
			}
			fastReceived.Store(i)
		}
		fastDone <- nil
	}()

	for i := int64(1); i <= total; i++ {
		for i-fastReceived.Load() > 32 {
			time.Sleep(time.Millisecond)
		}
		hub.Publish(model.TripPosition{
			ID:          i,
			TripID:      tripID,
			Coordinates: model.Coordinates{Latitude: 55.75, Longitude: 37.61},
			RecordedAt:  time.Now().UTC(),
		})
	}

	if err := <-fastDone; err != nil {
		t.Fatalf("fast client failed: %v", err)
	}

	select {
	case slowRPCErr := <-doneCh:
		if status.Code(slowRPCErr) != codes.ResourceExhausted {
			t.Fatalf("expected slow RPC handler to exit with ResourceExhausted without client reading, got %v", slowRPCErr)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("slow client RPC remained open while client was not reading")
	}

	hub.CloseTrip(tripID)

	if _, err := fastStream.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("expected fast stream EOF after finish, got %v", err)
	}

	select {
	case fastRPCErr := <-doneCh:
		if fastRPCErr != nil {
			t.Fatalf("expected fast RPC handler nil error on finish, got %v", fastRPCErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("fast RPC handler did not exit")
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
