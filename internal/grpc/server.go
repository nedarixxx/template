package grpc

import (
	"context"

	"google.golang.org/grpc"

	tripv1 "github.com/nedarixxx/template/internal/generated/trip/v1"
	createTrip "github.com/nedarixxx/template/internal/grpc/trip/create"
	finishTrip "github.com/nedarixxx/template/internal/grpc/trip/finish"
	getTrip "github.com/nedarixxx/template/internal/grpc/trip/get"
	createPosition "github.com/nedarixxx/template/internal/grpc/trip/position/create"
	listPositions "github.com/nedarixxx/template/internal/grpc/trip/position/list"
	watchPositions "github.com/nedarixxx/template/internal/grpc/trip/position/watch"
)

type Server struct {
	tripv1.UnimplementedTripServiceServer
	createHandler         *createTrip.Handler
	getHandler            *getTrip.Handler
	finishHandler         *finishTrip.Handler
	createPositionHandler *createPosition.Handler
	listPositionsHandler  *listPositions.Handler
	watchPositionsHandler *watchPositions.Handler
}

func NewServer(
	createHandler *createTrip.Handler,
	getHandler *getTrip.Handler,
	finishHandler *finishTrip.Handler,
	createPositionHandler *createPosition.Handler,
	listPositionsHandler *listPositions.Handler,
	watchPositionsHandler *watchPositions.Handler,
) *Server {
	return &Server{
		createHandler:         createHandler,
		getHandler:            getHandler,
		finishHandler:         finishHandler,
		createPositionHandler: createPositionHandler,
		listPositionsHandler:  listPositionsHandler,
		watchPositionsHandler: watchPositionsHandler,
	}
}

func (s *Server) CreateTrip(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	return s.createHandler.Handle(ctx, req)
}

func (s *Server) GetTrip(ctx context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	return s.getHandler.Handle(ctx, req)
}

func (s *Server) FinishTrip(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	return s.finishHandler.Handle(ctx, req)
}

func (s *Server) AddPosition(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	return s.createPositionHandler.Handle(ctx, req)
}

func (s *Server) ListPositions(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	return s.listPositionsHandler.Handle(ctx, req)
}

func (s *Server) WatchTripPositions(
	req *tripv1.WatchTripPositionsRequest,
	stream grpc.ServerStreamingServer[tripv1.Position],
) error {
	return s.watchPositionsHandler.Handle(req, stream)
}
