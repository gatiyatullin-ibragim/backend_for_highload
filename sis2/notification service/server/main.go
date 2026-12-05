package main

import (
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"golang.org/x/sync/singleflight"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"

	"notification-service/cache"
	"notification-service/metrics"
	pb "notification-service/pb"
	"notification-service/queue"
	"notification-service/resilience"
	"notification-service/store"
)

// Server реализует NotificationServiceServer.
//
// SIS 4: перед БД стоит Redis (cache-aside для статуса, кэш ключей идемпотентности),
// после записи событие уходит в Kafka, доставку делает worker (MODE=worker, worker.go).
// Каждая зависимость обёрнута в timeout + circuit breaker; Redis и Kafka деградируют мягко.
type Server struct {
	pb.UnimplementedNotificationServiceServer
	store store.Store
	cache *cache.Cache    // nil => без кэша
	prod  *queue.Producer // nil => без Kafka (как в SIS 2/3)
	dbBr  *resilience.Breaker
	dbTO  time.Duration
	sf    singleflight.Group // склейка одновременных промахов по одному id (защита от cache stampede)
}

func dbFailure(err error) bool {
	return err != nil && !errors.Is(err, store.ErrNotFound) && !errors.Is(err, store.ErrInvalid) &&
		!errors.Is(err, context.Canceled)
}

// db — вызов хранилища: собственный таймаут + breaker. При открытом breaker запрос сразу
// получает Unavailable, а не ждёт таймаута в очереди к перегруженной/упавшей БД.
func (s *Server) db(ctx context.Context, op string, fn func(ctx context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, s.dbTO)
	defer cancel()
	start := time.Now()
	err := s.dbBr.Do(func() error { return fn(ctx) }, dbFailure)
	metrics.DBDuration.WithLabelValues(op).Observe(time.Since(start).Seconds())
	if dbFailure(err) && !errors.Is(err, resilience.ErrOpen) {
		metrics.LogSampled("db", "%s after %v: %v", op, time.Since(start).Round(time.Millisecond), err)
	}
	return err
}

// 1. Приём уведомления с идемпотентностью.
func (s *Server) SendNotification(ctx context.Context, req *pb.SendRequest) (*pb.SendResponse, error) {
	key := req.GetIdempotencyKey()
	// Быстрый путь повтора: ключ уже в Redis — в БД не идём.
	if key != "" {
		if id, ok := s.cache.Idem(ctx, key); ok {
			return &pb.SendResponse{NotificationId: id, Status: "accepted (idempotent)"}, nil
		}
	}
	n := store.NewNotification{
		IdempotencyKey: key,
		UserID:         req.GetUserId(),
		TemplateID:     req.GetTemplateId(),
		Channel:        req.GetChannel(),
		Payload:        req.GetPayload(),
	}
	var (
		id      string
		created bool
	)
	// Повтор записи безопасен благодаря ключу идемпотентности; повторяем только сбои
	// соединения/таймауты и только пока жив дедлайн клиента.
	err := resilience.Retry(ctx, 2, 20*time.Millisecond, 100*time.Millisecond,
		func(err error) bool { return dbFailure(err) && !errors.Is(err, resilience.ErrOpen) && key != "" },
		func() error {
			return s.db(ctx, "create", func(ctx context.Context) (err error) {
				id, created, err = s.store.Create(ctx, n)
				return err
			})
		})
	if err != nil {
		return nil, toGRPCError(err)
	}
	if !created {
		s.cache.Put(ctx, key, id, nil)
		return &pb.SendResponse{NotificationId: id, Status: "accepted (idempotent)"}, nil
	}
	// Write-through: сразу кладём accepted в кэш, чтобы GetStatus сразу после Send не шёл
	// в БД (и не попадал на отстающую реплику — read-your-writes из SIS 3 решается кэшем).
	s.cache.Put(ctx, key, id, map[string]string{id: "accepted"})
	s.prod.Publish(queue.Event{ID: id, UserID: n.UserID, Channel: n.Channel,
		TemplateID: n.TemplateID, Payload: n.Payload, CreatedAt: time.Now()})
	return &pb.SendResponse{NotificationId: id, Status: "accepted"}, nil
}

// 2. Статус уведомления: cache-aside.
func (s *Server) GetStatus(ctx context.Context, req *pb.StatusRequest) (*pb.StatusResponse, error) {
	id := req.GetNotificationId()
	if st, ok := s.cache.Status(ctx, id); ok {
		return &pb.StatusResponse{NotificationId: id, Status: st}, nil
	}
	v, err, _ := s.sf.Do(id, func() (any, error) {
		var st string
		err := s.db(ctx, "status", func(ctx context.Context) (err error) {
			st, err = s.store.Status(ctx, id)
			return err
		})
		if err == nil {
			s.cache.Put(ctx, "", "", map[string]string{id: st})
		}
		return st, err
	})
	if err != nil {
		return nil, toGRPCError(err)
	}
	return &pb.StatusResponse{NotificationId: id, Status: v.(string)}, nil
}

func toGRPCError(err error) error {
	switch {
	case errors.Is(err, store.ErrNotFound):
		return status.Error(codes.NotFound, "notification not found")
	case errors.Is(err, store.ErrInvalid):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, resilience.ErrOpen):
		return status.Error(codes.Unavailable, "storage unavailable (circuit open)")
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return status.FromContextError(err).Err()
	default:
		log.Printf("[store] error: %v", err)
		return status.Error(codes.Internal, "internal error")
	}
}

// guard — серверный интерцептор: bulkhead + дедлайн по умолчанию + метрики.
//
// Bulkhead (load shedding): не больше maxInflight запросов одновременно на под. Лишние сразу
// получают RESOURCE_EXHAUSTED — лучше быстро отказать части запросов, чем раздуть очередь
// и таймаутить все (клиент повторит на другом поде).
func guard(maxInflight int, defTimeout time.Duration) grpc.UnaryServerInterceptor {
	sem := make(chan struct{}, maxInflight)
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		if info.FullMethod == healthpb.Health_Check_FullMethodName {
			return h(ctx, req)
		}
		select {
		case sem <- struct{}{}:
		default:
			metrics.Shed.Inc()
			metrics.RPCDuration.WithLabelValues(info.FullMethod, codes.ResourceExhausted.String()).Observe(0)
			return nil, status.Error(codes.ResourceExhausted, "server overloaded")
		}
		defer func() { <-sem }()
		metrics.Inflight.Inc()
		defer metrics.Inflight.Dec()
		if _, ok := ctx.Deadline(); !ok {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, defTimeout)
			defer cancel()
		}
		start := time.Now()
		resp, err := h(ctx, req)
		metrics.RPCDuration.WithLabelValues(info.FullMethod, status.Code(err).String()).Observe(time.Since(start).Seconds())
		return resp, err
	}
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func envInt(k string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(k)); err == nil {
		return v
	}
	return def
}

func envDur(k string, def time.Duration) time.Duration {
	if v, err := time.ParseDuration(os.Getenv(k)); err == nil {
		return v
	}
	return def
}

// STORE=memory (по умолчанию, как в SIS 2) или STORE=postgres (БД из SIS 3).
func newStore(ctx context.Context) (store.Store, error) {
	if env("STORE", "memory") != "postgres" {
		return store.NewMemory(), nil
	}
	return store.NewPostgres(ctx,
		env("DATABASE_URL", "postgres://postgres@127.0.0.1:6432/notif?sslmode=disable"),
		os.Getenv("DATABASE_RO_URL"), // пусто => читаем с primary
		3*time.Second)
}

// openStore ждёт БД при старте (в k8s под может подняться раньше PostgreSQL).
func openStore() store.Store {
	deadline := time.Now().Add(envDur("STARTUP_TIMEOUT", 60*time.Second))
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		st, err := newStore(ctx)
		cancel()
		if err == nil {
			return st
		}
		if time.Now().After(deadline) {
			log.Fatalf("store: %v", err)
		}
		log.Printf("store not ready: %v; retrying", err)
		time.Sleep(2 * time.Second)
	}
}

func main() {
	if env("MODE", "api") == "worker" {
		runWorker()
		return
	}
	runAPI()
}

func runAPI() {
	st := openStore()
	defer st.Close()

	srv := &Server{
		store: st,
		dbBr:  resilience.NewBreaker("postgres", envInt("DB_BREAKER_THRESHOLD", 20), 2*time.Second, metrics.OnBreakerChange),
		dbTO:  envDur("DB_TIMEOUT", 500*time.Millisecond),
	}
	if addr := os.Getenv("REDIS_ADDR"); addr != "" {
		srv.cache = cache.New(addr, envDur("REDIS_TIMEOUT", 50*time.Millisecond))
		defer srv.cache.Close()
	}
	if brokers := os.Getenv("KAFKA_BROKERS"); brokers != "" {
		p, err := queue.NewProducer(brokers)
		if err != nil {
			log.Fatalf("kafka: %v", err)
		}
		srv.prod = p
	}

	// MaxConnectionAge: gRPC держит одно HTTP/2-соединение вечно, а k8s Service балансирует
	// только соединения (L4). Без этого новые поды после scale-out HPA не получают трафика.
	// Сервер раз в MAX_CONN_AGE просит клиента переподключиться (GOAWAY) → нагрузка перераспределяется.
	var opts []grpc.ServerOption
	opts = append(opts, grpc.ChainUnaryInterceptor(guard(envInt("MAX_INFLIGHT", 512), envDur("REQUEST_TIMEOUT", time.Second))))
	if age := envDur("MAX_CONN_AGE", 30*time.Second); age > 0 {
		opts = append(opts, grpc.KeepaliveParams(keepalive.ServerParameters{
			MaxConnectionAge: age, MaxConnectionAgeGrace: 10 * time.Second,
		}))
	}
	grpcServer := grpc.NewServer(opts...)
	pb.RegisterNotificationServiceServer(grpcServer, srv)
	hs := health.NewServer()
	healthpb.RegisterHealthServer(grpcServer, hs)

	// HTTP :8080 — liveness/readiness для k8s и /metrics для Prometheus.
	var shuttingDown atomic.Bool
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		// Готовность — только локальное состояние пода (стартовал и не завершается).
		// SIS 4, прогон R: проверка БД в readiness при рестарте PgBouncer сделала unready ВСЕ поды
		// разом → headless DNS опустел → клиенты получали UNAVAILABLE ещё минуты после того, как
		// PgBouncer поднялся. Отказ общей зависимости обрабатывает breaker (быстрый UNAVAILABLE),
		// а не выкидывание подов из балансировки. БД проверяется один раз при старте (openStore).
		if shuttingDown.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	go func() { log.Println(http.ListenAndServe(":8080", mux)) }()

	listener, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}
	go func() {
		log.Printf("gRPC server is running on :50051 (STORE=%s, redis=%v, kafka=%v)",
			env("STORE", "memory"), srv.cache != nil, srv.prod != nil)
		if err := grpcServer.Serve(listener); err != nil {
			log.Fatalf("failed to serve: %v", err)
		}
	}()

	// Graceful shutdown: SIGTERM → readiness=false → пауза, пока k8s уберёт под из Endpoints →
	// GracefulStop дожидается текущих запросов → дослать буфер Kafka.
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	<-sig
	log.Println("shutting down")
	shuttingDown.Store(true)
	hs.Shutdown()
	time.Sleep(envDur("SHUTDOWN_DRAIN", 5*time.Second))
	done := make(chan struct{})
	go func() { grpcServer.GracefulStop(); close(done) }()
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		grpcServer.Stop()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	srv.prod.Close(ctx)
	cancel()
}
