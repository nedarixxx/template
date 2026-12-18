package push_test

import (
	"context"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/nedarixxx/template/internal/gateway/push"
	pushv1 "github.com/nedarixxx/template/internal/generated/push/v1"
)

type stubPushServer struct {
	pushv1.UnimplementedPushServiceServer
	mu      sync.Mutex
	reqs    []*pushv1.SendPushRequest
	handler func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error)
}

func (s *stubPushServer) SendPush(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
	s.mu.Lock()
	s.reqs = append(s.reqs, req)
	fn := s.handler
	s.mu.Unlock()

	if fn != nil {
		return fn(ctx, req)
	}
	return &pushv1.SendPushResponse{
		MessageId:  uuid.New().String(),
		AcceptedAt: timestamppb.Now(),
	}, nil
}

func newBufconnPushClient(
	t *testing.T,
	srv pushv1.PushServiceServer,
	timeout time.Duration,
	opts ...push.GRPCOption,
) *push.GRPCClient {
	t.Helper()

	lis := bufconn.Listen(1024 * 1024)
	grpcSrv := grpc.NewServer()
	pushv1.RegisterPushServiceServer(grpcSrv, srv)

	go func() {
		_ = grpcSrv.Serve(lis)
	}()
	t.Cleanup(func() {
		grpcSrv.Stop()
		_ = lis.Close()
	})

	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("failed to create bufconn client: %v", err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
	})

	return push.NewGRPCClientWithConn(conn, timeout, opts...)
}

func TestGRPCClient_RequestPosition_Success(t *testing.T) {
	srv := &stubPushServer{}
	client := newBufconnPushClient(t, srv, time.Second)

	driverID := uuid.New()
	tripID := uuid.New()

	if err := client.RequestPosition(context.Background(), driverID, tripID); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	srv.mu.Lock()
	defer srv.mu.Unlock()
	if len(srv.reqs) != 1 {
		t.Fatalf("expected 1 grpc request, got %d", len(srv.reqs))
	}
	req := srv.reqs[0]
	if req.RecipientId != driverID.String() || req.Kind != pushv1.PushKind_PUSH_KIND_REQUEST_POSITION || req.Data["trip_id"] != tripID.String() {
		t.Fatalf("unexpected grpc payload: %+v", req)
	}
}

func TestGRPCClient_RequestPosition_DistinguishesErrorCodesInMetricsAndLogs(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })

	counter, err := mp.Meter("test").Int64Counter("tripgo.push.requests")
	if err != nil {
		t.Fatalf("failed to create counter: %v", err)
	}
	durationHist, err := mp.Meter("test").Float64Histogram("rpc.client.duration")
	if err != nil {
		t.Fatalf("failed to create histogram: %v", err)
	}

	var logBuf strings.Builder
	logger := slog.New(slog.NewJSONHandler(io.MultiWriter(&logBuf), nil))

	srv := &stubPushServer{}
	client := newBufconnPushClient(
		t,
		srv,
		80*time.Millisecond,
		push.WithGRPCLogger(logger),
		push.WithGRPCRequestsCounter(counter),
		push.WithGRPCDurationHistogram(durationHist),
	)

	cases := []struct {
		name    string
		want    codes.Code
		handler func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error)
	}{
		{
			name: "unavailable",
			want: codes.Unavailable,
			handler: func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
				return nil, status.Error(codes.Unavailable, "service unavailable")
			},
		},
		{
			name: "resource exhausted",
			want: codes.ResourceExhausted,
			handler: func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
				return nil, status.Error(codes.ResourceExhausted, "rate limited")
			},
		},
		{
			name: "deadline exceeded",
			want: codes.DeadlineExceeded,
			handler: func(ctx context.Context, _ *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
				<-ctx.Done()
				return nil, status.FromContextError(ctx.Err()).Err()
			},
		},
	}

	for _, tc := range cases {
		srv.mu.Lock()
		srv.handler = tc.handler
		srv.mu.Unlock()

		reqErr := client.RequestPosition(context.Background(), uuid.New(), uuid.New())
		if reqErr == nil {
			t.Fatalf("%s: expected error", tc.name)
		}
		if !strings.Contains(reqErr.Error(), tc.want.String()) {
			t.Fatalf("%s: expected error to mention %s, got %v", tc.name, tc.want.String(), reqErr)
		}
	}

	logs := logBuf.String()
	for _, codeName := range []string{"Unavailable", "ResourceExhausted", "DeadlineExceeded"} {
		if !strings.Contains(logs, codeName) {
			t.Fatalf("expected logs to contain grpc_code %s, got:\n%s", codeName, logs)
		}
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect metrics failed: %v", err)
	}

	seenCodes := make(map[string]bool)
	seenDurationCodes := make(map[string]bool)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			switch m.Name {
			case "tripgo.push.requests":
				sum := m.Data.(metricdata.Sum[int64])
				for _, dp := range sum.DataPoints {
					for _, attr := range dp.Attributes.ToSlice() {
						if string(attr.Key) == "grpc_code" {
							seenCodes[attr.Value.AsString()] = true
						}
					}
				}
			case "rpc.client.duration":
				hist := m.Data.(metricdata.Histogram[float64])
				for _, dp := range hist.DataPoints {
					var method, code string
					for _, attr := range dp.Attributes.ToSlice() {
						if string(attr.Key) == "rpc.method" {
							method = attr.Value.AsString()
						}
						if string(attr.Key) == "rpc.grpc.status_code" {
							code = attr.Value.AsString()
						}
					}
					if method == "SendPush" && code != "" {
						seenDurationCodes[code] = true
					}
				}
			}
		}
	}

	for _, codeName := range []string{"Unavailable", "ResourceExhausted", "DeadlineExceeded"} {
		if !seenCodes[codeName] {
			t.Fatalf("expected metric grpc_code=%s to be recorded, got %+v", codeName, seenCodes)
		}
		if !seenDurationCodes[codeName] {
			t.Fatalf("expected rpc.client.duration with rpc.grpc.status_code=%s, got %+v", codeName, seenDurationCodes)
		}
	}
}
