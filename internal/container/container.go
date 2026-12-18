package container

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/google/uuid"

	"github.com/nedarixxx/template/internal/config"
	"github.com/nedarixxx/template/internal/consumer/tripcommands"
	pushGateway "github.com/nedarixxx/template/internal/gateway/push"
	grpcTransport "github.com/nedarixxx/template/internal/grpc"
	createGrpc "github.com/nedarixxx/template/internal/grpc/trip/create"
	finishGrpc "github.com/nedarixxx/template/internal/grpc/trip/finish"
	getGrpc "github.com/nedarixxx/template/internal/grpc/trip/get"
	createPosGrpc "github.com/nedarixxx/template/internal/grpc/trip/position/create"
	listPosGrpc "github.com/nedarixxx/template/internal/grpc/trip/position/list"
	watchPosGrpc "github.com/nedarixxx/template/internal/grpc/trip/position/watch"
	httpTransport "github.com/nedarixxx/template/internal/http"
	createHttp "github.com/nedarixxx/template/internal/http/trip/create"
	finishHttp "github.com/nedarixxx/template/internal/http/trip/finish"
	getHttp "github.com/nedarixxx/template/internal/http/trip/get"
	createPosHttp "github.com/nedarixxx/template/internal/http/trip/position/create"
	listPosHttp "github.com/nedarixxx/template/internal/http/trip/position/list"
	"github.com/nedarixxx/template/internal/infra/kafka"
	"github.com/nedarixxx/template/internal/infra/postgres"
	"github.com/nedarixxx/template/internal/infra/postgres/transaction"
	"github.com/nedarixxx/template/internal/infra/telemetry"
	"github.com/nedarixxx/template/internal/positionstream"
	tripRepo "github.com/nedarixxx/template/internal/repository/trip"
	createUC "github.com/nedarixxx/template/internal/usecase/trip/create"
	finishUC "github.com/nedarixxx/template/internal/usecase/trip/finish"
	getUC "github.com/nedarixxx/template/internal/usecase/trip/get"
	createPosUC "github.com/nedarixxx/template/internal/usecase/trip/position/create"
	listPosUC "github.com/nedarixxx/template/internal/usecase/trip/position/list"
	"github.com/nedarixxx/template/internal/worker/positions"
)

type pushClient interface {
	RequestPosition(ctx context.Context, driverID, tripID uuid.UUID) error
}

type Container struct {
	DB               *postgres.Client
	Server           *httpTransport.Server
	GRPCServer       *grpcTransport.Server
	PositionsPool    *positions.Pool
	PositionHub      *positionstream.Hub
	EventProducer    *kafka.TripEventProducer
	CommandsConsumer *kafka.Consumer
	closePush        func() error
}

func initPushGateway(cfg *config.Config, tel *telemetry.Telemetry, logger *slog.Logger) (pushClient, func() error, error) {
	if cfg.PushTransport == "http" {
		return pushGateway.NewClient(cfg.PushHTTPURL, cfg.PushRequestTimeout), nil, nil
	}

	grpcPushOpts := []pushGateway.GRPCOption{pushGateway.WithGRPCLogger(logger)}
	if tel != nil {
		if tel.PushRequestsCounter != nil {
			grpcPushOpts = append(grpcPushOpts, pushGateway.WithGRPCRequestsCounter(tel.PushRequestsCounter))
		}
		if tel.RPCClientDuration != nil {
			grpcPushOpts = append(grpcPushOpts, pushGateway.WithGRPCDurationHistogram(tel.RPCClientDuration))
		}
	}

	grpcPushClient, err := pushGateway.NewGRPCClient(cfg.PushGRPCAddr, cfg.PushRequestTimeout, grpcPushOpts...)
	if err != nil {
		return nil, nil, fmt.Errorf("init push grpc client: %w", err)
	}
	return grpcPushClient, grpcPushClient.Close, nil
}

func initEventProducer(cfg *config.Config, tel *telemetry.Telemetry, logger *slog.Logger) (*kafka.TripEventProducer, error) {
	producerOpts := []kafka.ProducerOption{kafka.WithProducerLogger(logger)}
	if tel != nil {
		if tel.EventsPublishedCounter != nil {
			producerOpts = append(producerOpts, kafka.WithEventsPublishedCounter(tel.EventsPublishedCounter))
		}
		if tel.MessagingPublishDuration != nil {
			producerOpts = append(producerOpts, kafka.WithPublishDurationHistogram(tel.MessagingPublishDuration))
		}
	}
	return kafka.NewTripEventProducer(cfg.BrokerBrokers, cfg.TripEventsTopic, producerOpts...)
}

func initCommandsConsumer(cfg *config.Config, tel *telemetry.Telemetry, logger *slog.Logger, handler kafka.MessageHandler) (*kafka.Consumer, error) {
	consumerOpts := []kafka.ConsumerOption{kafka.WithConsumerLogger(logger)}
	if tel != nil {
		if tel.CommandsConsumedCounter != nil {
			consumerOpts = append(consumerOpts, kafka.WithCommandsConsumedCounter(tel.CommandsConsumedCounter))
		}
		if tel.CommandsDLQCounter != nil {
			consumerOpts = append(consumerOpts, kafka.WithDLQMetrics(tel.CommandsDLQCounter))
		}
		if tel.MessagingPublishDuration != nil {
			consumerOpts = append(consumerOpts, kafka.WithDLQPublishDurationHistogram(tel.MessagingPublishDuration))
		}
	}
	return kafka.NewConsumer(
		kafka.ConsumerConfig{
			Brokers:  cfg.BrokerBrokers,
			Topic:    cfg.TripCommandsTopic,
			DLQTopic: cfg.TripCommandsDLQTopic,
			Group:    cfg.ConsumerGroup,
		},
		handler,
		consumerOpts...,
	)
}

func New(ctx context.Context, cfg *config.Config, tel *telemetry.Telemetry, logger *slog.Logger) (*Container, error) {
	// 1 Инфраструктура БД
	db, err := postgres.New(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("init postgres: %w", err)
	}

	// 2 Репозиторий и транзакции
	txManager := transaction.NewManager(db.Pool)
	repo := tripRepo.New(db.Pool)

	// Фоновый пул и гейтвей
	pushGW, closePush, err := initPushGateway(cfg, tel, logger)
	if err != nil {
		db.Close()
		return nil, err
	}

	var poolMetrics positions.PoolMetrics
	if tel != nil {
		poolMetrics = positions.PoolMetrics{
			StaleChecks:              tel.StaleChecksCounter,
			StaleTripsRowsRead:       tel.StaleTripsRowsReadCounter,
			PositionRequests:         tel.PositionRequestsCounter,
			PositionRequestsDuration: tel.PositionRequestsDuration,
		}
	}

	poolCfg := positions.PoolConfig{
		Workers:        cfg.PositionWorkers,
		QueueSize:      cfg.PositionQueueSize,
		RequestTimeout: cfg.PushRequestTimeout,
		CheckInterval:  cfg.PositionCheckInterval,
		StaleAfter:     cfg.PositionStaleAfter,
		BatchSize:      cfg.PositionBatchSize,
	}

	positionsPool := positions.NewPool(repo, pushGW, poolCfg, poolMetrics, logger, nil)
	if tel != nil {
		if err := tel.RegisterPositionPoolMetrics(
			func() int64 { return int64(positionsPool.Queue().Size()) },
			positionsPool.ActiveWorkers,
		); err != nil {
			if closePush != nil {
				_ = closePush()
			}
			db.Close()
			return nil, fmt.Errorf("register pool gauges: %w", err)
		}
	}

	eventProducer, err := initEventProducer(cfg, tel, logger)
	if err != nil {
		if closePush != nil {
			_ = closePush()
		}
		db.Close()
		return nil, fmt.Errorf("init kafka producer: %w", err)
	}

	positionHub := positionstream.NewHub(64)

	// 3 Сценарии (Use Cases)
	ucCreate := createUC.New(repo, txManager)
	ucGet := getUC.New(repo)
	ucFinish := finishUC.New(
		repo,
		txManager,
		finishUC.WithEventPublisher(eventProducer),
		finishUC.WithTripClosedNotifier(positionHub),
	)
	ucCreatePos := createPosUC.New(
		repo,
		txManager,
		positionsPool,
		createPosUC.WithPositionBroadcaster(positionHub),
	)
	ucListPos := listPosUC.New(repo)

	var cmdOpts []tripcommands.Option
	if tel != nil && tel.TripsCreatedCounter != nil {
		cmdOpts = append(cmdOpts, tripcommands.WithCreatedCounter(tel.TripsCreatedCounter))
	}
	cmdHandler := tripcommands.New(repo, txManager, ucCreate, cmdOpts...)

	cmdConsumer, err := initCommandsConsumer(cfg, tel, logger, cmdHandler.Handle)
	if err != nil {
		positionHub.CloseAll()
		eventProducer.Close()
		if closePush != nil {
			_ = closePush()
		}
		db.Close()
		return nil, fmt.Errorf("init kafka consumer: %w", err)
	}
	if tel != nil {
		if err := tel.RegisterConsumerLagMetrics(cfg.TripCommandsTopic, cmdConsumer.LagByPartition); err != nil {
			cmdConsumer.Stop(ctx)
			positionHub.CloseAll()
			eventProducer.Close()
			if closePush != nil {
				_ = closePush()
			}
			db.Close()
			return nil, fmt.Errorf("register consumer lag gauge: %w", err)
		}
	}

	// 4 HTTP-ручки с бизнес-метриками
	var createOpts []createHttp.Option
	var grpcCreateOpts []createGrpc.Option
	if tel != nil && tel.TripsCreatedCounter != nil {
		createOpts = append(createOpts, createHttp.WithCounter(tel.TripsCreatedCounter))
		grpcCreateOpts = append(grpcCreateOpts, createGrpc.WithCounter(tel.TripsCreatedCounter))
	}
	hCreate := createHttp.New(ucCreate, createOpts...)
	gCreate := createGrpc.New(ucCreate, grpcCreateOpts...)

	hGet := getHttp.New(ucGet)
	gGet := getGrpc.New(ucGet)

	var finishOpts []finishHttp.Option
	var grpcFinishOpts []finishGrpc.Option
	if tel != nil && tel.TripsCompletedCounter != nil {
		finishOpts = append(finishOpts, finishHttp.WithCounter(tel.TripsCompletedCounter))
		grpcFinishOpts = append(grpcFinishOpts, finishGrpc.WithCounter(tel.TripsCompletedCounter))
	}
	hFinish := finishHttp.New(ucFinish, finishOpts...)
	gFinish := finishGrpc.New(ucFinish, grpcFinishOpts...)

	var createPosOpts []createPosHttp.Option
	var grpcCreatePosOpts []createPosGrpc.Option
	if tel != nil && tel.PositionsSavedCounter != nil {
		createPosOpts = append(createPosOpts, createPosHttp.WithCounter(tel.PositionsSavedCounter))
		grpcCreatePosOpts = append(grpcCreatePosOpts, createPosGrpc.WithCounter(tel.PositionsSavedCounter))
	}
	hCreatePos := createPosHttp.New(ucCreatePos, createPosOpts...)
	gCreatePos := createPosGrpc.New(ucCreatePos, grpcCreatePosOpts...)

	hListPos := listPosHttp.New(ucListPos)
	gListPos := listPosGrpc.New(ucListPos)
	gWatchPos := watchPosGrpc.New(ucGet, positionHub)

	// 5 Композиция серверов
	server := httpTransport.NewServer(hCreate, hGet, hFinish, hCreatePos, hListPos, db)
	grpcServer := grpcTransport.NewServer(gCreate, gGet, gFinish, gCreatePos, gListPos, gWatchPos)

	return &Container{
		DB:               db,
		Server:           server,
		GRPCServer:       grpcServer,
		PositionsPool:    positionsPool,
		PositionHub:      positionHub,
		EventProducer:    eventProducer,
		CommandsConsumer: cmdConsumer,
		closePush:        closePush,
	}, nil
}

func (c *Container) Close() {
	if c.PositionHub != nil {
		c.PositionHub.CloseAll()
	}
	if c.EventProducer != nil {
		c.EventProducer.Close()
	}
	if c.closePush != nil {
		_ = c.closePush()
	}
	if c.DB != nil {
		c.DB.Close()
	}
}
