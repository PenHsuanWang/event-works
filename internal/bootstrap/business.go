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
	"sync/atomic"
	"time"

	"github.com/PenHsuanWang/event-works/internal/adapter/inbound/authjwt"
	"github.com/PenHsuanWang/event-works/internal/adapter/inbound/httpapi"
	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/kafka"
	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/postgres"
	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/schema"
	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/application/execution"
	"github.com/PenHsuanWang/event-works/internal/application/publication"
	"github.com/PenHsuanWang/event-works/internal/config"
	"github.com/PenHsuanWang/event-works/internal/domain"
	"github.com/PenHsuanWang/event-works/internal/processor/passthrough"
	"github.com/PenHsuanWang/event-works/internal/processor/transform"
)

const maxLocalPEMOrJWKSFileBytes int64 = 256 << 10

func runBusiness(ctx context.Context, cfg config.Config, logger *slog.Logger) error {
	if cfg.Business == nil {
		return fmt.Errorf("business runtime enabled without validated BusinessConfig")
	}
	bcfg := cfg.Business
	if err := bcfg.Validate(); err != nil {
		return fmt.Errorf("invalid business config: %w", err)
	}

	// 1. Build authentication key set & JWT Bearer verifier (fail closed).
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

	// 2. Build deny-by-default server-owned authorization policy.
	authorizer, err := buildAuthorizer(bcfg.Authz)
	if err != nil {
		return fmt.Errorf("build authorizer: %w", err)
	}

	// 3. Build immutable versioned processor registry with compiled reference processors.
	registry, err := buildProcessorRegistry()
	if err != nil {
		return fmt.Errorf("build processor registry: %w", err)
	}
	schemaCompiler := schema.NewCompiler(schema.DefaultValidatorOptions())

	// 4. Open PostgreSQL store, verify schema version 3, and run startup capacity reconciliation.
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
	cleanupPG := true
	defer func() {
		if cleanupPG {
			pgStore.Close()
		}
	}()

	if _, err := pgStore.ReconcileCapacity(startupCtx); err != nil {
		return fmt.Errorf("startup capacity reconciliation failed: %w", err)
	}

	// 5. Load, validate, compile, and register configured immutable pipeline revisions & activations.
	if err := bootstrapPipelines(startupCtx, bcfg, registry, schemaCompiler, pgStore); err != nil {
		return fmt.Errorf("bootstrap pipelines: %w", err)
	}

	// 6. Build single reusable external Kafka producer adapter (Decision M/N).
	kafkaAdapterCfg, err := buildKafkaAdapterConfig(bcfg)
	if err != nil {
		return fmt.Errorf("build kafka config: %w", err)
	}
	producer, err := kafka.NewProducer(kafkaAdapterCfg)
	if err != nil {
		return fmt.Errorf("create kafka producer: %w", err)
	}
	cleanupKafka := true
	defer func() {
		if cleanupKafka {
			producer.Close()
		}
	}()

	// 7. Wire narrow application services, worker pool, and publication relay pool.
	admitSvc, err := execution.NewAdmissionService(authorizer, pgStore, pgStore, schemaCompiler, execution.AdmissionLimits{
		MaxActiveJobs:   bcfg.Runtime.MaxActiveJobs,
		MaxLogicalBytes: bcfg.Runtime.MaxLogicalBytes,
		RetryAfterHint:  5 * time.Second,
	})
	if err != nil {
		return fmt.Errorf("build admission service: %w", err)
	}
	querySvc, err := execution.NewJobQueryService(authorizer, pgStore)
	if err != nil {
		return fmt.Errorf("build job query service: %w", err)
	}

	instanceID := newInstanceOwnerID()
	workerPool, err := execution.NewWorkerPool(execution.WorkerPoolConfig{
		WorkerOwner:     "worker-" + instanceID,
		WorkerSlots:     bcfg.Runtime.WorkerSlots,
		ClaimBatchSize:  bcfg.Runtime.ClaimBatchSize,
		PollInterval:    bcfg.Runtime.PollInterval,
		AttemptTimeout:  bcfg.Runtime.AttemptTimeout,
		LeaseDuration:   bcfg.Runtime.LeaseDuration,
		RenewalInterval: bcfg.Runtime.RenewalInterval,
		ReapInterval:    bcfg.Runtime.ReapInterval,
		ReapBatchSize:   bcfg.Runtime.ReapBatchSize,
		RetryBaseDelay:  bcfg.Runtime.RetryBaseDelay,
		RetryMaxDelay:   bcfg.Runtime.RetryMaxDelay,
		MaxLogicalBytes: bcfg.Runtime.MaxLogicalBytes,
	}, pgStore, pgStore, registry, schemaCompiler)
	if err != nil {
		return fmt.Errorf("build worker pool: %w", err)
	}

	relayPool, err := publication.NewRelayPool(publication.RelayPoolConfig{
		RelayOwner:      "relay-" + instanceID,
		RelaySlots:      bcfg.Runtime.RelaySlots,
		ClaimBatchSize:  bcfg.Runtime.RelayClaimBatchSize,
		PollInterval:    bcfg.Runtime.PollInterval,
		DeliveryTimeout: bcfg.Runtime.PublishDeliveryTimeout,
		LeaseDuration:   bcfg.Runtime.PublicationLeaseDuration,
		RenewalInterval: bcfg.Runtime.PublicationRenewalInterval,
		ReapInterval:    bcfg.Runtime.ReapInterval,
		ReapBatchSize:   bcfg.Runtime.ReapBatchSize,
		RetryBaseDelay:  bcfg.Runtime.RetryBaseDelay,
		RetryMaxDelay:   bcfg.Runtime.RetryMaxDelay,
		CommitTimeout:   bcfg.Runtime.Postgres.OperationTimeout,
	}, pgStore, producer)
	if err != nil {
		return fmt.Errorf("build publication relay pool: %w", err)
	}

	// 8. Wire explicit business HTTP router (/healthz, /readyz, POST /api/v1/jobs, GET /api/v1/jobs/{id}).
	admitHandler, err := httpapi.NewAdmissionHandler(httpapi.AdmissionHandlerConfig{
		Verifier:   verifier,
		Authorizer: authorizer,
		Admission:  admitSvc,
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

	var ready atomic.Bool
	handler, err := httpapi.NewWithBusiness(&ready, admitHandler, queryHandler)
	if err != nil {
		return fmt.Errorf("build business router: %w", err)
	}

	listener, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return err
	}
	defer listener.Close()

	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    32 << 10,
	}

	// Start bounded worker and relay loops, then mark /readyz ready.
	loopCtx, stopLoops := context.WithCancel(context.Background())
	workerDone := make(chan error, 1)
	relayDone := make(chan error, 1)
	go func() { workerDone <- workerPool.Run(loopCtx) }()
	go func() { relayDone <- relayPool.Run(loopCtx) }()

	httpDone := make(chan error, 1)
	go func() { httpDone <- srv.Serve(listener) }()

	ready.Store(true)
	defer ready.Store(false)
	logger.Info("business HTTP runtime listening",
		"addr", listener.Addr().String(),
		"pipelines", len(bcfg.Pipelines),
		"worker_slots", bcfg.Runtime.WorkerSlots,
		"relay_slots", bcfg.Runtime.RelaySlots,
	)

	// Wait for termination signal or unexpected HTTP server error.
	var serveErr error
	select {
	case serveErr = <-httpDone:
		ready.Store(false)
	case <-ctx.Done():
		ready.Store(false)
	}

	// Coordinated bounded shutdown sequence (Decision P/Q):
	// 1) /readyz already set false
	// 2) stop HTTP intake & drain in-flight HTTP requests
	// 3) cancel worker & relay loops (stop claiming) and drain active attempts / T7 receipt commits
	// 4) close Kafka producer
	// 5) close PostgreSQL pool LAST
	totalBudget := bcfg.Runtime.ShutdownTimeout
	shutdownDeadline := time.Now().Add(totalBudget)

	httpBudget := min(8*time.Second, totalBudget/3)
	httpShutdownCtx, cancelHTTP := context.WithTimeout(context.Background(), httpBudget)
	shutdownErr := srv.Shutdown(httpShutdownCtx)
	cancelHTTP()
	if shutdownErr != nil {
		_ = srv.Close()
	}
	if serveErr == nil {
		serveErr = <-httpDone
	}

	stopLoops()
	waitForLoop := func(ch <-chan error) error {
		rem := time.Until(shutdownDeadline)
		if rem <= 0 {
			return context.DeadlineExceeded
		}
		timer := time.NewTimer(rem)
		defer timer.Stop()
		select {
		case err := <-ch:
			return err
		case <-timer.C:
			return context.DeadlineExceeded
		}
	}
	wErr := waitForLoop(workerDone)
	rErr := waitForLoop(relayDone)

	// Explicitly close Kafka producer first, then PostgreSQL pool last.
	cleanupKafka = false
	producer.Close()
	cleanupPG = false
	pgStore.Close()

	if shutdownErr != nil {
		return shutdownErr
	}
	if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
		return serveErr
	}
	if wErr != nil {
		return fmt.Errorf("worker pool shutdown: %w", wErr)
	}
	if rErr != nil {
		return fmt.Errorf("relay pool shutdown: %w", rErr)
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

func buildProcessorRegistry() (*application.ProcessorRegistry, error) {
	return application.NewProcessorRegistry([]application.ProcessorRegistration{
		{Key: passthrough.Key(), Processor: passthrough.New()},
		{Key: transform.Key(), Processor: transform.New()},
	})
}

func bootstrapPipelines(
	ctx context.Context,
	bcfg *config.BusinessConfig,
	registry *application.ProcessorRegistry,
	compiler application.SchemaCompiler,
	store application.PipelineStore,
) error {
	for _, pc := range bcfg.Pipelines {
		pipeID, err := domain.ParsePipelineID(pc.ID)
		if err != nil {
			return fmt.Errorf("pipeline %q id: %w", pc.ID, err)
		}
		rev, err := domain.ParsePipelineRevision(pc.Revision)
		if err != nil {
			return fmt.Errorf("pipeline %q revision: %w", pc.ID, err)
		}
		procID, err := domain.ParseProcessorID(pc.ProcessorID)
		if err != nil {
			return fmt.Errorf("pipeline %q processor_id: %w", pc.ID, err)
		}
		procVer, err := domain.ParseProcessorVersion(pc.ProcessorVersion)
		if err != nil {
			return fmt.Errorf("pipeline %q processor_version: %w", pc.ID, err)
		}
		procKey, err := domain.NewProcessorKey(procID, procVer)
		if err != nil {
			return fmt.Errorf("pipeline %q processor key: %w", pc.ID, err)
		}
		if _, err := registry.Resolve(procKey); err != nil {
			return fmt.Errorf("pipeline %q processor %s not registered: %w", pc.ID, procKey, err)
		}

		inBytes, err := readBoundedLocalFile(bcfg.ResolvePath(pc.InputSchemaFile), config.MaxLocalSchemaFileBytes)
		if err != nil {
			return fmt.Errorf("pipeline %q input_schema_file: %w", pc.ID, err)
		}
		outBytes, err := readBoundedLocalFile(bcfg.ResolvePath(pc.OutputSchemaFile), config.MaxLocalSchemaFileBytes)
		if err != nil {
			return fmt.Errorf("pipeline %q output_schema_file: %w", pc.ID, err)
		}
		addSchemas := make(map[string][]byte, len(pc.AdditionalSchemaFiles))
		for sid, spath := range pc.AdditionalSchemaFiles {
			b, err := readBoundedLocalFile(bcfg.ResolvePath(spath), config.MaxLocalSchemaFileBytes)
			if err != nil {
				return fmt.Errorf("pipeline %q additional schema %q: %w", pc.ID, sid, err)
			}
			addSchemas[sid] = b
		}

		keyField := ""
		switch pc.PartitionKeyMode {
		case "", "job_id":
			if pc.PartitionKeyField != "" {
				return fmt.Errorf("pipeline %q partition_key_field requires partition_key_mode=payload_field", pc.ID)
			}
		case "payload_field":
			if pc.PartitionKeyField == "" {
				return fmt.Errorf("pipeline %q partition_key_mode=payload_field requires partition_key_field", pc.ID)
			}
			keyField = pc.PartitionKeyField
		default:
			return fmt.Errorf("pipeline %q unsupported partition_key_mode %q", pc.ID, pc.PartitionKeyMode)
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
			return fmt.Errorf("pipeline %q snapshot validation: %w", pc.ID, err)
		}
		snap.Digest = digest
		if err := snap.Validate(); err != nil {
			return fmt.Errorf("pipeline %q snapshot: %w", pc.ID, err)
		}

		// Compile both input and output schemas at startup so broken schemas fail closed immediately.
		if _, err := compiler.Compile(snap.SchemaDocuments()); err != nil {
			return fmt.Errorf("pipeline %q compile schemas: %w", pc.ID, err)
		}

		if err := store.PutRevision(ctx, snap); err != nil {
			return fmt.Errorf("pipeline %q put immutable revision: %w", pc.ID, err)
		}
		if err := store.SetActivation(ctx, application.PipelineActivation{
			Pipeline:       pipeID,
			ActiveRevision: rev,
			Enabled:        pc.Enabled,
		}); err != nil {
			return fmt.Errorf("pipeline %q set activation: %w", pc.ID, err)
		}
	}
	return nil
}

func buildKafkaAdapterConfig(bcfg *config.BusinessConfig) (kafka.Config, error) {
	kc := bcfg.Kafka
	out := kafka.Config{
		Brokers:               kc.BootstrapBrokers,
		ClientID:              kc.ClientID,
		AllowedTopics:         kc.AllowedTopics,
		DeliveryTimeout:       kc.DeliveryTimeout,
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
