package bootstrap

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/PenHsuanWang/event-works/internal/adapter/inbound/authjwt"
	"github.com/PenHsuanWang/event-works/internal/adapter/inbound/httpapi"
	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/kafka"
	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/postgres"
	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/schema"
	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/telemetry"
	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/application/execution"
	"github.com/PenHsuanWang/event-works/internal/application/operations"
	"github.com/PenHsuanWang/event-works/internal/application/publication"
	"github.com/PenHsuanWang/event-works/internal/config"
	"github.com/PenHsuanWang/event-works/internal/domain"
	"github.com/PenHsuanWang/event-works/internal/processor/passthrough"
	"github.com/PenHsuanWang/event-works/internal/processor/transform"
)

const (
	maxLocalPEMOrJWKSFileBytes int64 = 256 << 10
	defaultReadinessInterval         = 1 * time.Second
)

// BusinessOptions provides optional runtime tuning seams (primarily for
// deterministic readiness/shutdown/network-isolation tests without altering production defaults).
type BusinessOptions struct {
	ReadinessInterval     time.Duration
	AllowRevisionRollback bool
	ExtraProcessors       []application.ProcessorRegistration
	// KafkaDialer optionally restricts all Kafka broker connections (including
	// metadata-advertised endpoints) during isolated integration tests (F11).
	KafkaDialer func(ctx context.Context, network, addr string) (net.Conn, error)
	// WrapHTTPHandler optionally wraps the business HTTP router for deterministic
	// in-flight HTTP drain barrier tests (F12). Leave nil in production.
	WrapHTTPHandler func(http.Handler) http.Handler
	// WrapPublisher optionally wraps the real EventPublisher for deterministic
	// ACK-before-T7 drain barrier and producer-close-timeout tests (F10/F12). Leave nil in production.
	WrapPublisher func(application.EventPublisher) application.EventPublisher
	// WrapDiagnosticsListener optionally wraps the bound diagnostics net.Listener
	// for deterministic unexpected-serve-failure tests (F03). Leave nil in production.
	WrapDiagnosticsListener func(net.Listener) net.Listener
}

// RunBusinessWithOptions launches the explicitly activated business runtime
// with optional tuning hooks (used by tests to verify F01/F02/F03 deterministically).
func RunBusinessWithOptions(ctx context.Context, cfg config.Config, logger *slog.Logger, opts BusinessOptions) error {
	return runBusinessWithOptions(ctx, cfg, logger, opts)
}

// ClassifyRuntimeErrorCode maps startup, migration, or shutdown errors strictly
// to allowlisted operational codes so raw OS, TLS, DB, or broker error text is
// never logged at exit (F02 / Decision X).
func ClassifyRuntimeErrorCode(err error) string {
	switch {
	case errors.Is(err, ErrInvalidCommand):
		return "INVALID_COMMAND"
	case errors.Is(err, application.ErrInvalidConfig):
		return "INVALID_CONFIG"
	case errors.Is(err, application.ErrAmbiguousCommit):
		return "AMBIGUOUS_COMMIT"
	case errors.Is(err, application.ErrCapacityDrift):
		return "CAPACITY_DRIFT"
	case errors.Is(err, application.ErrRevisionConflict):
		return "CONFIG_ACTIVATION_CONFLICT"
	case errors.Is(err, application.ErrDependencyUnavailable):
		return "DEPENDENCY_UNAVAILABLE"
	case errors.Is(err, context.DeadlineExceeded):
		return "SHUTDOWN_OR_STARTUP_TIMEOUT"
	case errors.Is(err, context.Canceled):
		return "CANCELED"
	default:
		return "RUNTIME_FAILURE"
	}
}

func runBusiness(ctx context.Context, cfg config.Config, logger *slog.Logger) error {
	return runBusinessWithOptions(ctx, cfg, logger, BusinessOptions{})
}

// businessReadiness tracks bounded admission readiness for GET /readyz (F02):
//   - Immediate false on shutdown (lifecycleReady=false).
//   - Reflects live PostgreSQL availability AND shared capacity.integrity_blocked
//     within <= 1 probe interval using a single primary-key GetCapacity read
//     (never running a full-table ReconcileCapacity scan per HTTP probe).
//   - Independent of transient Kafka outages (durable admission remains valid).
//   - /healthz remains strictly independent of external dependencies.
type businessReadiness struct {
	lifecycleReady   atomic.Bool
	admissionReady   atomic.Bool
	integrityBlocked atomic.Bool
	lastProbeNano    atomic.Int64
	staleWindow      time.Duration
	mu               sync.RWMutex
	pgOK             bool
	pgObservedAt     time.Time
	kafkaHasRun      bool
	kafkaOK          bool
	kafkaObservedAt  time.Time
}

func newBusinessReadiness(interval time.Duration) *businessReadiness {
	br := &businessReadiness{
		staleWindow: max(3*interval, 500*time.Millisecond),
	}
	return br
}

func (r *businessReadiness) isReady(_ context.Context) bool {
	if !r.lifecycleReady.Load() || !r.admissionReady.Load() {
		return false
	}
	last := r.lastProbeNano.Load()
	if last == 0 {
		return false
	}
	return time.Since(time.Unix(0, last)) <= r.staleWindow
}

func (r *businessReadiness) probeOnce(
	ctx context.Context,
	capStore application.CapacityStore,
	cfgReader application.ConfigActivationReader,
	expectedGen int64,
	expectedDigest string,
	timeout time.Duration,
) bool {
	pCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	now := time.Now().UTC()
	snap, err := capStore.GetCapacity(pCtx)
	if err != nil {
		r.admissionReady.Store(false)
		r.lastProbeNano.Store(now.UnixNano())
		r.mu.Lock()
		r.pgOK = false
		r.pgObservedAt = now
		r.mu.Unlock()
		return false
	}
	r.integrityBlocked.Store(snap.IntegrityBlocked)
	r.mu.Lock()
	r.pgOK = true
	r.pgObservedAt = now
	r.mu.Unlock()
	if snap.IntegrityBlocked {
		r.admissionReady.Store(false)
		r.lastProbeNano.Store(now.UnixNano())
		return false
	}
	if cfgReader != nil && expectedGen > 0 {
		cfgState, cfgErr := cfgReader.GetConfigActivationState(pCtx)
		if cfgErr != nil || cfgState.Generation != expectedGen || cfgState.ConfigDigest != expectedDigest {
			r.admissionReady.Store(false)
			r.lastProbeNano.Store(now.UnixNano())
			return false
		}
	}
	r.admissionReady.Store(true)
	r.lastProbeNano.Store(now.UnixNano())
	return true
}

func (r *businessReadiness) recordKafkaProbe(ok bool, observedAt time.Time) {
	r.mu.Lock()
	r.kafkaHasRun = true
	r.kafkaOK = ok
	r.kafkaObservedAt = observedAt.UTC()
	r.mu.Unlock()
}

func (r *businessReadiness) dependencyObservations(pgStale, kafkaStale time.Duration, telObs application.DependencyObservation) []application.DependencyObservation {
	r.mu.RLock()
	pgOK, pgAt := r.pgOK, r.pgObservedAt
	kHas, kOK, kAt := r.kafkaHasRun, r.kafkaOK, r.kafkaObservedAt
	r.mu.RUnlock()

	pgObs := application.DependencyObservation{Name: "postgresql", Status: application.DependencyUnknown, StaleAfter: pgStale}
	if !pgAt.IsZero() {
		ts := pgAt
		pgObs.ObservedAt = &ts
		if pgStale > 0 && time.Since(pgAt) > pgStale {
			pgObs.Status = application.DependencyStale
		} else if pgOK {
			pgObs.Status = application.DependencyHealthy
		} else {
			pgObs.Status = application.DependencyUnavailable
		}
	}

	kObs := application.DependencyObservation{Name: "kafka", Status: application.DependencyUnknown, StaleAfter: kafkaStale}
	if kHas && !kAt.IsZero() {
		ts := kAt
		kObs.ObservedAt = &ts
		if kafkaStale > 0 && time.Since(kAt) > kafkaStale {
			kObs.Status = application.DependencyStale
		} else if kOK {
			kObs.Status = application.DependencyHealthy
		} else {
			kObs.Status = application.DependencyUnavailable
		}
	}
	return []application.DependencyObservation{pgObs, kObs, telObs}
}

type runtimeStatusSnapshotter struct {
	buildVersion string
	configGen    int64
	readiness    *businessReadiness
	workers      *execution.WorkerPool
	relays       *publication.RelayPool
	tracer       *telemetry.OTelTracer
	limits       application.SafeRuntimeLimits
	pgStale      time.Duration
	kafkaStale   time.Duration
}

func (s *runtimeStatusSnapshotter) RuntimeStatusSnapshot(ctx context.Context) application.RuntimeStatusSnapshot {
	return application.RuntimeStatusSnapshot{
		ObservedAt:       time.Now().UTC(),
		BuildVersion:     s.buildVersion,
		Profile:          "business",
		BusinessEnabled:  true,
		Ready:            s.readiness.isReady(ctx),
		ConfigGeneration: s.configGen,
		IntegrityBlocked: s.readiness.integrityBlocked.Load(),
		ActiveWorkers:    s.workers.ActiveWorkers(),
		ActivePublishers: s.relays.ActivePublishers(),
		Limits:           s.limits,
		Dependencies:     s.readiness.dependencyObservations(s.pgStale, s.kafkaStale, s.tracer.DependencyObservation(s.kafkaStale)),
	}
}

func runBusinessWithOptions(ctx context.Context, cfg config.Config, logger *slog.Logger, opts BusinessOptions) error {
	if cfg.Business == nil {
		return fmt.Errorf("business runtime enabled without validated BusinessConfig")
	}
	bcfg := cfg.Business
	if err := bcfg.Validate(); err != nil {
		return fmt.Errorf("invalid business config: %w", err)
	}

	// =========================================================================
	// PHASE 1 (F01): Complete offline pre-validation BEFORE touching PostgreSQL
	// or mutating any shared pipeline activation state.
	// =========================================================================

	// 1a. Build authentication key set & JWT Bearer verifier (fail closed).
	keySet, err := buildKeySet(bcfg)
	if err != nil {
		return fmt.Errorf("build auth key set: %w", err)
	}
	verifier, err := authjwt.NewVerifier(authjwt.Config{
		Issuer:            bcfg.Auth.Issuer,
		Audience:          bcfg.Auth.Audience,
		AllowedAlgorithms: bcfg.Auth.AllowedAlgorithms,
		AllowedTypes:      bcfg.Auth.AllowedTypes,
		ClockSkew:         bcfg.Auth.ClockSkew,
		RolesClaim:        bcfg.Auth.RolesClaim,
		ScopesClaim:       bcfg.Auth.ScopesClaim,
	}, keySet)
	if err != nil {
		return fmt.Errorf("build JWT verifier: %w", err)
	}

	// 1b. Build deny-by-default server-owned authorization policy.
	authorizer, err := buildAuthorizer(bcfg.Authz)
	if err != nil {
		return fmt.Errorf("build authorizer: %w", err)
	}

	// 1c. Build immutable versioned processor registry with compiled processors.
	registry, err := buildProcessorRegistry(opts.ExtraProcessors)
	if err != nil {
		return fmt.Errorf("build processor registry: %w", err)
	}
	schemaCompiler := schema.NewCompiler(schema.DefaultValidatorOptions())

	// 1d. Prepare & compile ALL configured pipelines (schemas, digests, processor keys, topics)
	// strictly BEFORE opening or mutating PostgreSQL!
	preparedPipelines, err := preparePipelines(bcfg, registry, schemaCompiler)
	if err != nil {
		return fmt.Errorf("prepare pipelines: %w", err)
	}
	activationDigest, err := application.ComputeActivationSetDigest(preparedPipelines)
	if err != nil {
		return fmt.Errorf("compute activation set digest: %w", err)
	}

	// 1e. Load & validate ALL Kafka TLS/SASL/timeout configuration and build reusable producer
	// strictly BEFORE mutating shared PostgreSQL pipeline activations!
	kafkaAdapterCfg, err := buildKafkaAdapterConfig(bcfg)
	if err != nil {
		return fmt.Errorf("build kafka config: %w", err)
	}
	kafkaAdapterCfg.Dialer = opts.KafkaDialer
	rawProducer, err := kafka.NewProducer(kafkaAdapterCfg)
	if err != nil {
		return fmt.Errorf("create kafka producer: %w", err)
	}
	var publisher application.EventPublisher = rawProducer
	if opts.WrapPublisher != nil {
		publisher = opts.WrapPublisher(rawProducer)
	}
	cleanupKafka := true
	defer func() {
		if cleanupKafka {
			publisher.Close()
		}
	}()

	// 1f. Build cursor HMAC signer and bounded OpenTelemetry tracer offline before touching DB.
	cursorSecret := []byte(bcfg.Operations.CursorHMACSecret)
	if len(cursorSecret) == 0 && bcfg.Runtime.Postgres.AllowInsecureTestMode {
		cursorSecret = make([]byte, application.MinCursorSecretBytes)
		if _, err := rand.Read(cursorSecret); err != nil {
			return fmt.Errorf("generate isolated test cursor secret: %w", err)
		}
	}
	cursorSigner, err := application.NewCursorSigner(cursorSecret)
	if err != nil {
		return fmt.Errorf("build cursor signer: %w", err)
	}

	telCfg := bcfg.Telemetry
	if telCfg.MaxQueueSize == 0 && telCfg.MaxExportBatchSize == 0 && telCfg.ExportTimeout == 0 && telCfg.OTLPEndpoint == "" {
		telCfg = config.DefaultTelemetryConfig()
	}
	otelTracer, err := telemetry.NewOTelTracer(ctx, telemetry.TracingConfig{
		ServiceName:           "event-works",
		ServiceVersion:        telCfg.BuildVersion,
		Endpoint:              telCfg.OTLPEndpoint,
		RequireTLS:            telCfg.RequireTLS,
		AllowInsecureTestMode: telCfg.AllowInsecureTestMode,
		SampleRatio:           telCfg.SampleRatio,
		MaxQueueSize:          telCfg.MaxQueueSize,
		MaxExportBatchSize:    telCfg.MaxExportBatchSize,
		ExportTimeout:         telCfg.ExportTimeout,
	})
	if err != nil {
		return fmt.Errorf("build OTel tracer: %w", err)
	}
	cleanupTracer := true
	defer func() {
		if cleanupTracer {
			sCtx, sCancel := context.WithTimeout(context.Background(), time.Second)
			_ = otelTracer.Shutdown(sCtx)
			sCancel()
		}
	}()

	// Build dedicated non-global Prometheus metrics registry & eagerly load/validate
	// diagnostics TLS certificates/keys offline BEFORE opening PostgreSQL or mutating
	// shared pipeline activations (F03, Decisions V & W).
	var pgStoreRef atomic.Pointer[postgres.Store]
	pipeNames := make([]string, len(bcfg.Pipelines))
	for i, p := range bcfg.Pipelines {
		pipeNames[i] = p.ID
	}
	procKeys := registry.SupportedKeys()
	procNames := make([]string, len(procKeys))
	for i, k := range procKeys {
		procNames[i] = k.ID().String()
	}
	promMetrics := telemetry.NewPrometheusMetrics(telemetry.MetricsConfig{
		BuildVersion:         telCfg.BuildVersion,
		ConfiguredPipelines:  pipeNames,
		ConfiguredProcessors: procNames,
		PoolStats: func() telemetry.PoolStatsSnapshot {
			s := pgStoreRef.Load()
			if s == nil {
				return telemetry.PoolStatsSnapshot{}
			}
			st := s.Stats()
			return telemetry.PoolStatsSnapshot{
				AcquiredConns: st.AcquiredConns,
				IdleConns:     st.IdleConns,
				TotalConns:    st.TotalConns,
				MaxConns:      st.MaxConns,
			}
		},
	})

	if err := bcfg.Diagnostics.Validate(); err != nil {
		return fmt.Errorf("validate diagnostics config: %w", err)
	}
	var diagServer *telemetry.DiagnosticsServer
	if bcfg.Diagnostics.Addr != "" {
		diagServer, err = telemetry.NewDiagnosticsServer(telemetry.DiagnosticsServerConfig{
			Addr:                         bcfg.Diagnostics.Addr,
			AllowUnauthenticatedLoopback: bcfg.Diagnostics.AllowUnauthenticatedLoopback,
			AuthToken:                    bcfg.Diagnostics.AuthToken,
			TLSCertFile:                  bcfg.ResolvePath(bcfg.Diagnostics.TLSCertFile),
			TLSKeyFile:                   bcfg.ResolvePath(bcfg.Diagnostics.TLSKeyFile),
			EnablePprof:                  bcfg.Diagnostics.EnablePprof,
			MetricsHandler:               promMetrics.Handler(),
		})
		if err != nil {
			return fmt.Errorf("build diagnostics server: %w", err)
		}
	}

	// =========================================================================
	// PHASE 2: Open PostgreSQL, verify schema v5, reconcile capacity, bind ports
	// (validating effective diagnostics listener exposure policy), and atomically
	// publish all revisions & activations in one transaction.
	// =========================================================================
	startupCtx, cancelStartup := context.WithTimeout(ctx, 15*time.Second)
	defer cancelStartup()

	pgStore, err := postgres.NewStore(startupCtx, postgres.Config{
		DSN:                   bcfg.Runtime.Postgres.DSN,
		MaxConns:              bcfg.Runtime.Postgres.MaxConns,
		MinConns:              bcfg.Runtime.Postgres.MinConns,
		ConnectTimeout:        bcfg.Runtime.Postgres.ConnectTimeout,
		OperationTimeout:      bcfg.Runtime.Postgres.OperationTimeout,
		LockTimeout:           bcfg.Runtime.Postgres.LockTimeout,
		StatementTimeout:      bcfg.Runtime.Postgres.StatementTimeout,
		MaxConnLifetime:       bcfg.Runtime.Postgres.MaxConnLifetime,
		MaxConnIdleTime:       bcfg.Runtime.Postgres.MaxConnIdleTime,
		RequireTLS:            bcfg.Runtime.Postgres.RequireTLS,
		AllowInsecureTestMode: bcfg.Runtime.Postgres.AllowInsecureTestMode,
		ExpectedSchemaVersion: postgres.CurrentSchemaVersion,
	})
	if err != nil {
		return fmt.Errorf("open postgres store: %w", err)
	}
	pgStoreRef.Store(pgStore)
	cleanupPG := true
	defer func() {
		if cleanupPG {
			pgStore.Close()
		}
	}()

	if _, err := pgStore.ReconcileCapacity(startupCtx); err != nil {
		return fmt.Errorf("startup capacity reconciliation failed: %w", err)
	}

	// Wire narrow application services, worker pool, relay pool, operations service, and HTTP handlers
	// BEFORE publishing shared pipeline activations so any config/wiring failure
	// leaves persistent activations completely untouched.
	admitSvc, err := execution.NewAdmissionService(authorizer, pgStore, pgStore, schemaCompiler, execution.AdmissionLimits{
		MaxActiveJobs:   bcfg.Runtime.MaxActiveJobs,
		MaxLogicalBytes: bcfg.Runtime.MaxLogicalBytes,
		RetryAfterHint:  5 * time.Second,
	})
	if err != nil {
		return fmt.Errorf("build admission service: %w", err)
	}
	// F01 #10 & Decision R / F09: Bind runtime compatibility checks AND authoritative
	// configuration-set generation fence so stale or incompatible instances never admit new work.
	admitSvc.WithRuntimeCompatibility(registry, bcfg.Kafka.AllowedTopics)
	admitSvc.WithConfigFence(bcfg.ConfigGeneration, activationDigest)
	admitSvc.WithMetrics(promMetrics)

	querySvc, err := execution.NewJobQueryService(authorizer, pgStore)
	if err != nil {
		return fmt.Errorf("build job query service: %w", err)
	}

	instanceID := newInstanceOwnerID()
	workerPool, err := execution.NewWorkerPool(execution.WorkerPoolConfig{
		WorkerOwner:         "worker-" + instanceID,
		WorkerSlots:         bcfg.Runtime.WorkerSlots,
		ClaimBatchSize:      bcfg.Runtime.ClaimBatchSize,
		PollInterval:        bcfg.Runtime.PollInterval,
		AttemptTimeout:      bcfg.Runtime.AttemptTimeout,
		LeaseDuration:       bcfg.Runtime.LeaseDuration,
		RenewalInterval:     bcfg.Runtime.RenewalInterval,
		ReapInterval:        bcfg.Runtime.ReapInterval,
		ReapBatchSize:       bcfg.Runtime.ReapBatchSize,
		RetryBaseDelay:      bcfg.Runtime.RetryBaseDelay,
		RetryMaxDelay:       bcfg.Runtime.RetryMaxDelay,
		MaxLogicalBytes:     bcfg.Runtime.MaxLogicalBytes,
		RequireScopedClaims: true,
		ClaimEligibility: application.JobClaimEligibility{
			Processors: registry.SupportedKeys(),
		},
		Metrics: promMetrics,
		Tracer:  otelTracer,
	}, pgStore, pgStore, registry, schemaCompiler)
	if err != nil {
		return fmt.Errorf("build worker pool: %w", err)
	}

	relayPool, err := publication.NewRelayPool(publication.RelayPoolConfig{
		RelayOwner:          "relay-" + instanceID,
		RelaySlots:          bcfg.Runtime.RelaySlots,
		ClaimBatchSize:      bcfg.Runtime.RelayClaimBatchSize,
		PollInterval:        bcfg.Runtime.PollInterval,
		DeliveryTimeout:     bcfg.Runtime.PublishDeliveryTimeout,
		LeaseDuration:       bcfg.Runtime.PublicationLeaseDuration,
		RenewalInterval:     bcfg.Runtime.PublicationRenewalInterval,
		ReapInterval:        bcfg.Runtime.ReapInterval,
		ReapBatchSize:       bcfg.Runtime.ReapBatchSize,
		RetryBaseDelay:      bcfg.Runtime.RetryBaseDelay,
		RetryMaxDelay:       bcfg.Runtime.RetryMaxDelay,
		CommitTimeout:       bcfg.Runtime.Postgres.OperationTimeout,
		RequireScopedClaims: true,
		ClaimEligibility: application.PublicationClaimEligibility{
			AllowedTopics: bcfg.Kafka.AllowedTopics,
		},
		Metrics: promMetrics,
		Tracer:  otelTracer,
		OnClaimError: func(err error, committedClaims int) {
			if logger != nil {
				logger.Warn("publication relay claim error",
					"error_code", publication.ClassifyClaimErrorCode(err),
					"suppressed_count", publication.SuppressedClaimErrors(err),
					"committed_claims_dispatched", committedClaims,
					"ambiguous_commit", errors.Is(err, application.ErrAmbiguousCommit),
				)
			}
		},
	}, pgStore, publisher)
	if err != nil {
		return fmt.Errorf("build publication relay pool: %w", err)
	}

	probeInterval := opts.ReadinessInterval
	if probeInterval <= 0 {
		probeInterval = defaultReadinessInterval
	}
	probeTimeout := min(time.Second, bcfg.Runtime.Postgres.OperationTimeout)
	readiness := newBusinessReadiness(probeInterval)

	backlogInterval := bcfg.Operations.BacklogProbeInterval
	if backlogInterval <= 0 {
		backlogInterval = config.DefaultOperationsConfig().BacklogProbeInterval
	}
	kafkaProbeInterval := bcfg.Operations.KafkaProbeInterval
	if kafkaProbeInterval <= 0 {
		kafkaProbeInterval = config.DefaultOperationsConfig().KafkaProbeInterval
	}

	statusProvider := &runtimeStatusSnapshotter{
		buildVersion: telCfg.BuildVersion,
		configGen:    bcfg.ConfigGeneration,
		readiness:    readiness,
		workers:      workerPool,
		relays:       relayPool,
		tracer:       otelTracer,
		pgStale:      max(3*probeInterval, time.Second),
		kafkaStale:   max(3*kafkaProbeInterval, time.Second),
		limits: application.SafeRuntimeLimits{
			WorkerSlots:      bcfg.Runtime.WorkerSlots,
			RelaySlots:       bcfg.Runtime.RelaySlots,
			MaxActiveJobs:    bcfg.Runtime.MaxActiveJobs,
			MaxLogicalBytes:  bcfg.Runtime.MaxLogicalBytes,
			MaxBodyBytes:     bcfg.HTTPLimits.MaxBodyBytes,
			MaxPayloadBytes:  bcfg.HTTPLimits.MaxPayloadBytes,
			DefaultPageLimit: application.DefaultPageLimit,
			MaxPageLimit:     application.MaxPageLimit,
		},
	}

	opsSvc, err := operations.NewService(operations.Config{
		Authorizer:       authorizer,
		ReadStore:        pgStore,
		Jobs:             pgStore,
		Pipelines:        pgStore,
		ExecutionStore:   pgStore,
		PublicationStore: pgStore,
		CursorSigner:     cursorSigner,
		RuntimeStatus:    statusProvider,
		Metrics:          promMetrics,
		MaxActiveJobs:    bcfg.Runtime.MaxActiveJobs,
		MaxLogicalBytes:  bcfg.Runtime.MaxLogicalBytes,
	})
	if err != nil {
		return fmt.Errorf("build operations service: %w", err)
	}

	admitHandler, err := httpapi.NewAdmissionHandler(httpapi.AdmissionHandlerConfig{
		Verifier:   verifier,
		Authorizer: authorizer,
		Admission:  admitSvc,
		Tracer:     otelTracer,
		Limits: httpapi.AdmissionLimits{
			MaxBodyBytes:       bcfg.HTTPLimits.MaxBodyBytes,
			MaxPayloadBytes:    bcfg.HTTPLimits.MaxPayloadBytes,
			MaxJSONDepth:       bcfg.HTTPLimits.MaxJSONDepth,
			MaxAuthHeaderBytes: bcfg.HTTPLimits.MaxAuthHeaderBytes,
		},
	})
	if err != nil {
		return fmt.Errorf("build admission handler: %w", err)
	}
	queryHandler, err := httpapi.NewJobQueryHandler(httpapi.JobQueryHandlerConfig{
		Verifier:           verifier,
		Query:              querySvc,
		MaxAuthHeaderBytes: bcfg.HTTPLimits.MaxAuthHeaderBytes,
	})
	if err != nil {
		return fmt.Errorf("build job query handler: %w", err)
	}
	opsHandlers, err := httpapi.NewOperationsHandlers(httpapi.OperationsHandlerConfig{
		Verifier:           verifier,
		Query:              opsSvc,
		Retry:              opsSvc,
		MaxAuthHeaderBytes: bcfg.HTTPLimits.MaxAuthHeaderBytes,
	})
	if err != nil {
		return fmt.Errorf("build operations handlers: %w", err)
	}

	handler, err := httpapi.NewWithOperations(httpapi.OperationsRouterConfig{
		ReadyCheck:   readiness.isReady,
		AdmitHandler: admitHandler,
		QueryHandler: queryHandler,
		Ops:          opsHandlers,
		Metrics:      promMetrics,
	})
	if err != nil {
		return fmt.Errorf("build business operations router: %w", err)
	}
	if opts.WrapHTTPHandler != nil {
		handler = opts.WrapHTTPHandler(handler)
	}

	// Bind HTTP listener (and optional diagnostics listener) BEFORE publishing activations
	// so bind conflicts leave persistent DB activations completely untouched.
	listener, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return err
	}
	defer listener.Close()

	var diagListener net.Listener
	if diagServer != nil {
		diagListener, err = net.Listen("tcp", bcfg.Diagnostics.Addr)
		if err != nil {
			return fmt.Errorf("listen diagnostics addr: %w", err)
		}
		if opts.WrapDiagnosticsListener != nil {
			diagListener = opts.WrapDiagnosticsListener(diagListener)
		}
		if err := diagServer.ValidateListener(diagListener); err != nil {
			_ = diagListener.Close()
			return fmt.Errorf("validate diagnostics listener: %w", err)
		}
		defer diagListener.Close()
	}

	// Atomically register all revisions and publish generation-fenced activations in ONE SQL TX (Decision R / F09).
	if err := pgStore.SyncPipelineActivations(startupCtx, application.PipelineActivationSyncRequest{
		Generation:            bcfg.ConfigGeneration,
		Entries:               preparedPipelines,
		AllowRevisionRollback: bcfg.AllowRevisionRollback || opts.AllowRevisionRollback,
	}); err != nil {
		return fmt.Errorf("sync pipeline activations: %w", err)
	}

	// Run initial readiness observation (must succeed to mark ready) and initial cached backlog/Kafka probes.
	if !readiness.probeOnce(startupCtx, pgStore, pgStore, bcfg.ConfigGeneration, activationDigest, probeTimeout) {
		return fmt.Errorf("initial admission readiness probe failed")
	}
	promMetrics.SetDependencyUp("postgresql", true, time.Now().UTC())
	if bl, blErr := pgStore.GetBacklogSnapshot(startupCtx); blErr == nil {
		promMetrics.SetBacklogSnapshot(bl, true)
	} else {
		promMetrics.SetBacklogSnapshot(application.BacklogSnapshot{}, false)
	}
	// Non-blocking bounded initial Kafka connectivity observation (Kafka outage never blocks startup readiness).
	{
		kCtx, kCancel := context.WithTimeout(startupCtx, probeTimeout)
		kOK := rawProducer.Ping(kCtx) == nil
		kCancel()
		now := time.Now().UTC()
		readiness.recordKafkaProbe(kOK, now)
		promMetrics.SetDependencyUp("kafka", kOK, now)
	}

	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    32 << 10,
	}

	// Start bounded readiness + backlog + Kafka observation loop (F02, Decision R, Decision W).
	probeCtx, stopProbe := context.WithCancel(context.Background())
	probeDone := make(chan struct{})
	go func() {
		defer close(probeDone)
		readyTicker := time.NewTicker(probeInterval)
		defer readyTicker.Stop()
		backlogTicker := time.NewTicker(backlogInterval)
		defer backlogTicker.Stop()
		kafkaTicker := time.NewTicker(kafkaProbeInterval)
		defer kafkaTicker.Stop()
		for {
			select {
			case <-probeCtx.Done():
				return
			case <-readyTicker.C:
				ok := readiness.probeOnce(probeCtx, pgStore, pgStore, bcfg.ConfigGeneration, activationDigest, probeTimeout)
				promMetrics.SetDependencyUp("postgresql", ok, time.Now().UTC())
			case <-backlogTicker.C:
				bCtx, bCancel := context.WithTimeout(probeCtx, probeTimeout)
				bl, blErr := pgStore.GetBacklogSnapshot(bCtx)
				bCancel()
				promMetrics.SetBacklogSnapshot(bl, blErr == nil)
			case <-kafkaTicker.C:
				kCtx, kCancel := context.WithTimeout(probeCtx, probeTimeout)
				kOK := rawProducer.Ping(kCtx) == nil
				kCancel()
				now := time.Now().UTC()
				readiness.recordKafkaProbe(kOK, now)
				promMetrics.SetDependencyUp("kafka", kOK, now)
			}
		}
	}()

	var diagDone chan error
	if diagServer != nil && diagListener != nil {
		diagDone = make(chan error, 1)
		go func() { diagDone <- diagServer.Serve(diagListener) }()
	}

	// F03: Separate stop-claim context (claimCtx) from active-work cancellation (workCtx).
	claimCtx, stopClaims := context.WithCancel(context.Background())
	workCtx, cancelWork := context.WithCancel(context.Background())
	workerDone := make(chan error, 1)
	relayDone := make(chan error, 1)
	go func() { workerDone <- workerPool.RunWithDrain(claimCtx, workCtx) }()
	go func() { relayDone <- relayPool.RunWithDrain(claimCtx, workCtx) }()

	httpDone := make(chan error, 1)
	go func() { httpDone <- srv.Serve(listener) }()

	readiness.lifecycleReady.Store(true)
	defer readiness.lifecycleReady.Store(false)
	logger.Info("business HTTP runtime listening",
		"addr", listener.Addr().String(),
		"pipelines", len(bcfg.Pipelines),
		"worker_slots", bcfg.Runtime.WorkerSlots,
		"relay_slots", bcfg.Runtime.RelaySlots,
		"readiness_probe_interval", probeInterval.String(),
	)

	// Wait for termination signal, unexpected business HTTP server error, or
	// unexpected configured diagnostics server termination (F03: locally owned
	// diagnostic listener failure triggers coordinated graceful shutdown, unlike
	// optional external OTLP collector outage which is non-blocking).
	var (
		serveErr     error
		diagServeErr error
		diagExited   bool
	)
	select {
	case serveErr = <-httpDone:
		readiness.lifecycleReady.Store(false)
	case diagServeErr = <-diagDone:
		diagExited = true
		readiness.lifecycleReady.Store(false)
	case <-ctx.Done():
		readiness.lifecycleReady.Store(false)
	}

	// =========================================================================
	// PHASE 3 (F03 / F10): Coordinated Bounded Shutdown Within ONE Absolute Deadline
	//   1) /readyz immediately false; stop readiness probe goroutine (bounded).
	//   2) Stop-claim barrier (stopClaims) immediately halts new T2/T6 claims.
	//   3) Stop new HTTP intake & drain active HTTP requests (srv.Shutdown).
	//   4) Allow in-flight cooperative processors, Kafka sends, lease renewals,
	//      and T4/T7 receipt commits to drain cleanly under workCtx until
	//      drainDeadline = shutdownDeadline - cleanupReserve.
	//   5) On grace deadline expiry, cancel workCtx (cooperative cancellation)
	//      and join remaining goroutines up to forceJoinDeadline.
	//   6) Close Kafka producer boundedly within remaining budget (returning an
	//      explicit error on timeout), then close PostgreSQL pool LAST boundedly
	//      within remaining budget (never closing PostgreSQL underneath active
	//      receipt commits during the allowed drain period).
	//   7) Aggregate every incomplete cleanup error — NEVER report nil graceful
	//      shutdown when HTTP, workers, relays, producer, or PostgreSQL timed out.
	// =========================================================================
	totalBudget := bcfg.Runtime.ShutdownTimeout
	shutdownDeadline := time.Now().Add(totalBudget)
	cleanupReserve := min(3*time.Second, totalBudget/4)
	drainDeadline := shutdownDeadline.Add(-cleanupReserve)

	stopProbe()
	probeWaitErr := waitChanBounded(probeDone, max(min(time.Second, time.Until(drainDeadline)), 50*time.Millisecond))

	// Immediately engage stop-claim barrier BEFORE waiting on HTTP drain.
	stopClaims()

	httpBudget := min(8*time.Second, totalBudget/3)
	if rem := time.Until(drainDeadline); rem < httpBudget && rem > 0 {
		httpBudget = rem
	}
	httpShutdownCtx, cancelHTTP := context.WithTimeout(context.Background(), max(httpBudget, 50*time.Millisecond))
	shutdownErr := srv.Shutdown(httpShutdownCtx)
	cancelHTTP()
	if shutdownErr != nil {
		_ = srv.Close()
	}
	if serveErr == nil {
		select {
		case serveErr = <-httpDone:
		case <-time.After(max(min(500*time.Millisecond, time.Until(shutdownDeadline)), 50*time.Millisecond)):
			if shutdownErr == nil {
				shutdownErr = context.DeadlineExceeded
			}
		}
	}

	// Wait for active workers & relays to drain cleanly while workCtx stays alive.
	workerFinished := false
	relayFinished := false
	var wErr, rErr error

	waitLoopsUntil := func(until time.Time) {
		for !workerFinished || !relayFinished {
			rem := time.Until(until)
			if rem <= 0 {
				return
			}
			timer := time.NewTimer(rem)
			var wCh <-chan error
			var rCh <-chan error
			if !workerFinished {
				wCh = workerDone
			}
			if !relayFinished {
				rCh = relayDone
			}
			select {
			case wErr = <-wCh:
				workerFinished = true
				timer.Stop()
			case rErr = <-rCh:
				relayFinished = true
				timer.Stop()
			case <-timer.C:
				return
			}
		}
	}

	waitLoopsUntil(drainDeadline)

	// If active work did not finish within the drain window, issue cooperative
	// cancellation and wait up to forceJoinDeadline (reserving cleanup budget for
	// Kafka producer and PostgreSQL pool closure within shutdownDeadline).
	cancelWork()
	if !workerFinished || !relayFinished {
		resourceCloseReserve := min(1*time.Second, cleanupReserve/2)
		forceJoinDeadline := shutdownDeadline.Add(-resourceCloseReserve)
		if time.Now().Before(forceJoinDeadline) {
			waitLoopsUntil(forceJoinDeadline)
		}
	}
	if !workerFinished {
		wErr = context.DeadlineExceeded
	}
	if !relayFinished {
		rErr = context.DeadlineExceeded
	}

	// Close optional diagnostics listener and telemetry exporter within remaining shutdown budget (F03, Decisions V & W).
	var diagShutErr error
	if diagServer != nil {
		diagBudget := max(min(2*time.Second, time.Until(shutdownDeadline)/3), 50*time.Millisecond)
		dCtx, dCancel := context.WithTimeout(context.Background(), diagBudget)
		diagShutErr = diagServer.Shutdown(dCtx)
		dCancel()
		if diagShutErr != nil {
			_ = diagServer.Close()
		}
		if diagDone != nil && !diagExited {
			select {
			case diagServeErr = <-diagDone:
				diagExited = true
			case <-time.After(max(min(500*time.Millisecond, time.Until(shutdownDeadline)/4), 50*time.Millisecond)):
				if diagShutErr == nil {
					diagShutErr = context.DeadlineExceeded
				}
			}
		}
	}

	cleanupTracer = false
	telBudget := min(time.Second, max(time.Until(shutdownDeadline)/3, 0))
	if telBudget > 0 {
		tCtx, tCancel := context.WithTimeout(context.Background(), telBudget)
		// Telemetry shutdown failure never masks committed business state (Decision V).
		_ = otelTracer.Shutdown(tCtx)
		tCancel()
	}

	// Close Kafka producer strictly within remaining shutdown budget (returning explicit error on timeout).
	cleanupKafka = false
	prodBudget := time.Until(shutdownDeadline) / 2
	if prodBudget < 0 {
		prodBudget = 0
	}
	prodCloseErr := closeResourceBounded("kafka producer close", publisher.Close, prodBudget)

	// Close PostgreSQL pool LAST strictly within remaining shutdown budget.
	cleanupPG = false
	pgBudget := time.Until(shutdownDeadline)
	if pgBudget < 0 {
		pgBudget = 0
	}
	pgCloseErr := closeResourceBounded("postgres pool close", pgStore.Close, pgBudget)

	var errs []error
	if probeWaitErr != nil {
		errs = append(errs, fmt.Errorf("readiness probe shutdown: %w", probeWaitErr))
	}
	if shutdownErr != nil {
		errs = append(errs, fmt.Errorf("http server shutdown: %w", shutdownErr))
	}
	if diagShutErr != nil {
		errs = append(errs, fmt.Errorf("diagnostics server shutdown: %w", diagShutErr))
	}
	if diagServeErr != nil && !errors.Is(diagServeErr, http.ErrServerClosed) {
		errs = append(errs, fmt.Errorf("diagnostics server serve: %w", diagServeErr))
	}
	if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
		errs = append(errs, fmt.Errorf("http server serve: %w", serveErr))
	}
	if wErr != nil {
		errs = append(errs, fmt.Errorf("worker pool shutdown: %w", wErr))
	}
	if rErr != nil {
		errs = append(errs, fmt.Errorf("relay pool shutdown: %w", rErr))
	}
	if prodCloseErr != nil {
		errs = append(errs, prodCloseErr)
	}
	if pgCloseErr != nil {
		errs = append(errs, pgCloseErr)
	}
	return errors.Join(errs...)
}

func waitChanBounded(ch <-chan struct{}, budget time.Duration) error {
	if budget <= 0 {
		select {
		case <-ch:
			return nil
		default:
			return context.DeadlineExceeded
		}
	}
	timer := time.NewTimer(budget)
	defer timer.Stop()
	select {
	case <-ch:
		return nil
	case <-timer.C:
		return context.DeadlineExceeded
	}
}

// closeResourceBounded invokes closeFn with a strict absolute budget and returns
// an explicit DeadlineExceeded error if the resource fails to close in time (F10).
func closeResourceBounded(label string, closeFn func(), budget time.Duration) error {
	if closeFn == nil {
		return nil
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		closeFn()
	}()
	if err := waitChanBounded(done, budget); err != nil {
		return fmt.Errorf("%s timed out after %s: %w", label, budget, err)
	}
	return nil
}

func buildKeySet(bcfg *config.BusinessConfig) (authjwt.KeySet, error) {
	if bcfg.Auth.JWKSURL != "" {
		return authjwt.NewJWKSKeySet(authjwt.JWKSConfig{
			Endpoint:           bcfg.Auth.JWKSURL,
			Timeout:            bcfg.Auth.JWKSTimeout,
			CacheTTL:           bcfg.Auth.JWKSCacheTTL,
			MinRefreshInterval: bcfg.Auth.JWKSMinRefreshInterval,
			MaxResponseBytes:   bcfg.Auth.JWKSMaxResponseBytes,
		}, nil)
	}
	raw, err := readBoundedLocalFile(bcfg.ResolvePath(bcfg.StaticJWKSFile), maxLocalPEMOrJWKSFileBytes)
	if err != nil {
		return nil, fmt.Errorf("read static_jwks_file: %w", err)
	}
	return authjwt.NewStaticKeySetFromJWKSJSON(raw)
}

func buildAuthorizer(cfg config.AuthzConfig) (*application.PolicyAuthorizer, error) {
	convert := func(in map[string]config.AuthzGrantConfig) (map[string]application.RoleGrant, error) {
		out := make(map[string]application.RoleGrant, len(in))
		for name, g := range in {
			caps := make([]application.Capability, 0, len(g.Capabilities))
			for _, c := range g.Capabilities {
				caps = append(caps, application.Capability(c))
			}
			pipes := make([]domain.PipelineID, 0, len(g.AllowedPipelines))
			for _, p := range g.AllowedPipelines {
				id, err := domain.ParsePipelineID(p)
				if err != nil {
					return nil, fmt.Errorf("authz grant %q invalid pipeline %q: %w", name, p, err)
				}
				pipes = append(pipes, id)
			}
			out[name] = application.RoleGrant{
				Capabilities:      caps,
				AllowedPipelines:  pipes,
				AllowAllPipelines: g.AllowAllPipelines,
			}
		}
		return out, nil
	}
	roles, err := convert(cfg.Roles)
	if err != nil {
		return nil, err
	}
	scopes, err := convert(cfg.Scopes)
	if err != nil {
		return nil, err
	}
	return application.NewPolicyAuthorizer(roles, scopes)
}

func buildProcessorRegistry(extra []application.ProcessorRegistration) (*application.ProcessorRegistry, error) {
	regs := []application.ProcessorRegistration{
		{Key: passthrough.Key(), Processor: passthrough.New()},
		{Key: transform.Key(), Processor: transform.New()},
	}
	regs = append(regs, extra...)
	return application.NewProcessorRegistry(regs)
}

// preparePipelines loads, validates, computes digests, and compiles ALL pipeline
// schemas strictly in memory BEFORE any PostgreSQL revision or activation mutation (F01).
func preparePipelines(
	bcfg *config.BusinessConfig,
	registry *application.ProcessorRegistry,
	compiler application.SchemaCompiler,
) ([]application.PipelineActivationEntry, error) {
	out := make([]application.PipelineActivationEntry, 0, len(bcfg.Pipelines))
	for _, pc := range bcfg.Pipelines {
		pipeID, err := domain.ParsePipelineID(pc.ID)
		if err != nil {
			return nil, fmt.Errorf("pipeline %q id: %w", pc.ID, err)
		}
		rev, err := domain.ParsePipelineRevision(pc.Revision)
		if err != nil {
			return nil, fmt.Errorf("pipeline %q revision: %w", pc.ID, err)
		}
		procID, err := domain.ParseProcessorID(pc.ProcessorID)
		if err != nil {
			return nil, fmt.Errorf("pipeline %q processor_id: %w", pc.ID, err)
		}
		procVer, err := domain.ParseProcessorVersion(pc.ProcessorVersion)
		if err != nil {
			return nil, fmt.Errorf("pipeline %q processor_version: %w", pc.ID, err)
		}
		procKey, err := domain.NewProcessorKey(procID, procVer)
		if err != nil {
			return nil, fmt.Errorf("pipeline %q processor key: %w", pc.ID, err)
		}
		if _, err := registry.Resolve(procKey); err != nil {
			return nil, fmt.Errorf("pipeline %q processor %s not registered: %w", pc.ID, procKey, err)
		}

		inBytes, err := readBoundedLocalFile(bcfg.ResolvePath(pc.InputSchemaFile), config.MaxLocalSchemaFileBytes)
		if err != nil {
			return nil, fmt.Errorf("pipeline %q input_schema_file: %w", pc.ID, err)
		}
		outBytes, err := readBoundedLocalFile(bcfg.ResolvePath(pc.OutputSchemaFile), config.MaxLocalSchemaFileBytes)
		if err != nil {
			return nil, fmt.Errorf("pipeline %q output_schema_file: %w", pc.ID, err)
		}
		addSchemas := make(map[string][]byte, len(pc.AdditionalSchemaFiles))
		for sid, spath := range pc.AdditionalSchemaFiles {
			b, err := readBoundedLocalFile(bcfg.ResolvePath(spath), config.MaxLocalSchemaFileBytes)
			if err != nil {
				return nil, fmt.Errorf("pipeline %q additional schema %q: %w", pc.ID, sid, err)
			}
			addSchemas[sid] = b
		}

		keyField := ""
		switch pc.PartitionKeyMode {
		case "", "job_id":
			if pc.PartitionKeyField != "" {
				return nil, fmt.Errorf("pipeline %q partition_key_field requires partition_key_mode=payload_field", pc.ID)
			}
		case "payload_field":
			if pc.PartitionKeyField == "" {
				return nil, fmt.Errorf("pipeline %q partition_key_mode=payload_field requires partition_key_field", pc.ID)
			}
			keyField = pc.PartitionKeyField
		default:
			return nil, fmt.Errorf("pipeline %q unsupported partition_key_mode %q", pc.ID, pc.PartitionKeyMode)
		}

		snap := application.PipelineRevisionSnapshot{
			Pipeline:               pipeID,
			Revision:               rev,
			Processor:              procKey,
			InputSchemaID:          pc.InputSchemaID,
			InputSchemaDigest:      application.ComputeSHA256Hex(inBytes),
			InputSchemaBytes:       inBytes,
			OutputSchemaID:         pc.OutputSchemaID,
			OutputSchemaDigest:     application.ComputeSHA256Hex(outBytes),
			OutputSchemaBytes:      outBytes,
			AdditionalSchemas:      addSchemas,
			EventType:              pc.EventType,
			EventSchemaVersion:     application.CanonicalEventSchemaVersion,
			EventSource:            application.CanonicalEventSource,
			Topic:                  pc.DestinationTopic,
			KeyField:               keyField,
			MaxProcessingAttempts:  pc.MaxProcessingAttempts,
			ProcessingDeadline:     pc.ProcessingDeadline,
			MaxPublicationAttempts: pc.MaxPublicationAttempts,
			PublicationDeadline:    pc.PublicationDeadline,
			MaxResultBytes:         pc.MaxResultBytes,
			MaxEventValueBytes:     pc.MaxEventValueBytes,
		}
		digest, err := snap.ComputeDigest()
		if err != nil {
			return nil, fmt.Errorf("pipeline %q snapshot validation: %w", pc.ID, err)
		}
		snap.Digest = digest
		if err := snap.Validate(); err != nil {
			return nil, fmt.Errorf("pipeline %q snapshot: %w", pc.ID, err)
		}

		// Compile both input and output schemas at startup BEFORE touching DB.
		if _, err := compiler.Compile(snap.SchemaDocuments()); err != nil {
			return nil, fmt.Errorf("pipeline %q compile schemas: %w", pc.ID, err)
		}

		out = append(out, application.PipelineActivationEntry{
			Snapshot: snap,
			Enabled:  pc.Enabled,
		})
	}
	return out, nil
}

func buildKafkaAdapterConfig(bcfg *config.BusinessConfig) (kafka.Config, error) {
	kc := bcfg.Kafka
	out := kafka.Config{
		Brokers:               kc.BootstrapBrokers,
		ClientID:              kc.ClientID,
		AllowedTopics:         kc.AllowedTopics,
		DeliveryTimeout:       kc.DeliveryTimeout,
		RequestTimeout:        kc.RequestTimeout,
		RequestRetries:        kc.MaxClientRetries,
		MaxBufferedRecords:    kc.MaxBufferedRecords,
		MaxBufferedBytes:      kc.MaxBufferedBytes,
		MaxRecordValueBytes:   kc.MaxRecordBytes,
		MaxKeyBytes:           application.MaxPublicationKeyBytes,
		MaxProducerBatchBytes: max(kafka.DefaultMaxProducerBatchBytes, kc.MaxRecordBytes+16384),
		RequireTLS:            kc.RequireTLS,
		AllowInsecureTestMode: kc.AllowInsecureTestMode,
		SASLMechanism:         kafka.SASLMechanism(kc.SASLMechanism),
		SASLUsername:          kc.SASLUsername,
		SASLPassword:          kc.SASLPassword,
	}
	if kc.TLSCAFile != "" {
		b, err := readBoundedLocalFile(bcfg.ResolvePath(kc.TLSCAFile), maxLocalPEMOrJWKSFileBytes)
		if err != nil {
			return kafka.Config{}, fmt.Errorf("read kafka tls_ca_file: %w", err)
		}
		out.TLSCACertPEM = b
	}
	if kc.TLSClientCertFile != "" {
		cert, err := readBoundedLocalFile(bcfg.ResolvePath(kc.TLSClientCertFile), maxLocalPEMOrJWKSFileBytes)
		if err != nil {
			return kafka.Config{}, fmt.Errorf("read kafka tls_client_cert_file: %w", err)
		}
		key, err := readBoundedLocalFile(bcfg.ResolvePath(kc.TLSClientKeyFile), maxLocalPEMOrJWKSFileBytes)
		if err != nil {
			return kafka.Config{}, fmt.Errorf("read kafka tls_client_key_file: %w", err)
		}
		out.TLSClientCertPEM = cert
		out.TLSClientKeyPEM = key
	}
	return out, nil
}

func readBoundedLocalFile(path string, maxBytes int64) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) > maxBytes {
		return nil, fmt.Errorf("file exceeds max size %d bytes", maxBytes)
	}
	return raw, nil
}

func newInstanceOwnerID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "ew-instance"
	}
	return hex.EncodeToString(b[:])
}
