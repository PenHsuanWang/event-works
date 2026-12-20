package bootstrap_test

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/kafka"
	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/postgres"
	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/domain"
)

const (
	pgDestructiveOptInEnv   = "EVENTWORKS_TEST_PG_ALLOW_DESTRUCTIVE"
	pgDestructiveOptInToken = "YES_DROP_EVENTWORKS_TEST_SCHEMA"
	pgDisposableCommentTag  = "eventworks_disposable_test_db"
	kafkaIsolatedOptInEnv   = "EVENTWORKS_TEST_KAFKA_ALLOW_ISOLATED"
	kafkaIsolatedOptInToken = "YES_ISOLATED_TEST_KAFKA"
)

type validatedPR05PGTarget struct {
	Database     string
	Host         string
	Port         uint16
	MigratorUser string
	RuntimeUser  string
}

// validatePR05PGIsolation enforces the complete PR04 F05-B / F11 destructive
// PostgreSQL safeguards using pgxpool.ParseConfig (NOT raw URL strings alone)
// before any destructive reset in bootstrap integration tests (F04).
func validatePR05PGIsolation(optIn, migratorDSN, runtimeDSN, expectedRuntimeRole string) (validatedPR05PGTarget, error) {
	if optIn != pgDestructiveOptInToken {
		return validatedPR05PGTarget{}, fmt.Errorf("destructive DB reset blocked: %s must equal %q", pgDestructiveOptInEnv, pgDestructiveOptInToken)
	}
	migCfg, err := pgxpool.ParseConfig(strings.TrimSpace(migratorDSN))
	if err != nil || migCfg == nil || migCfg.ConnConfig == nil {
		return validatedPR05PGTarget{}, fmt.Errorf("invalid migrator DSN")
	}
	runCfg, err := pgxpool.ParseConfig(strings.TrimSpace(runtimeDSN))
	if err != nil || runCfg == nil || runCfg.ConnConfig == nil {
		return validatedPR05PGTarget{}, fmt.Errorf("invalid runtime DSN")
	}
	if len(migCfg.ConnConfig.Fallbacks) > 0 || len(runCfg.ConnConfig.Fallbacks) > 0 {
		return validatedPR05PGTarget{}, fmt.Errorf("destructive test DSNs must not contain multi-host fallback targets")
	}
	mHost := strings.TrimSpace(migCfg.ConnConfig.Host)
	rHost := strings.TrimSpace(runCfg.ConnConfig.Host)
	if mHost == "" || !strings.EqualFold(mHost, rHost) {
		return validatedPR05PGTarget{}, fmt.Errorf("effective migrator host (%q) and runtime host (%q) must match", mHost, rHost)
	}
	if migCfg.ConnConfig.Port == 0 || migCfg.ConnConfig.Port != runCfg.ConnConfig.Port {
		return validatedPR05PGTarget{}, fmt.Errorf("effective migrator port (%d) and runtime port (%d) must match", migCfg.ConnConfig.Port, runCfg.ConnConfig.Port)
	}
	migDB := strings.TrimSpace(migCfg.ConnConfig.Database)
	runDB := strings.TrimSpace(runCfg.ConnConfig.Database)
	if migDB == "" || migDB != runDB {
		return validatedPR05PGTarget{}, fmt.Errorf("effective migrator database (%q) and runtime database (%q) must match", migDB, runDB)
	}
	lowerDB := strings.ToLower(migDB)
	if !strings.HasSuffix(lowerDB, "_test") || lowerDB == "postgres" || lowerDB == "eventworks" {
		return validatedPR05PGTarget{}, fmt.Errorf("effective database %q is not a dedicated *_test disposable database", migDB)
	}
	for _, forbidden := range []string{"prod", "staging", "stage", "live", "main"} {
		if strings.Contains(lowerDB, forbidden) {
			return validatedPR05PGTarget{}, fmt.Errorf("effective database %q contains forbidden non-disposable segment %q", migDB, forbidden)
		}
	}
	migUser := strings.TrimSpace(migCfg.ConnConfig.User)
	runUser := strings.TrimSpace(runCfg.ConnConfig.User)
	if migUser == "" || runUser == "" || migUser == runUser {
		return validatedPR05PGTarget{}, fmt.Errorf("effective migrator user (%q) and runtime user (%q) must be distinct non-empty roles", migUser, runUser)
	}
	if expectedRuntimeRole != "" && runUser != expectedRuntimeRole {
		return validatedPR05PGTarget{}, fmt.Errorf("effective runtime user (%q) does not match expected role (%q)", runUser, expectedRuntimeRole)
	}
	return validatedPR05PGTarget{
		Database:     migDB,
		Host:         mHost,
		Port:         migCfg.ConnConfig.Port,
		MigratorUser: migUser,
		RuntimeUser:  runUser,
	}, nil
}

// validatePR05KafkaIsolation enforces explicit isolated test broker and synthetic
// disposable topic safeguards so integration tests and subprocess helpers can
// never accidentally write to staging or production Kafka clusters (F04).
func validatePR05KafkaIsolation(optIn string, brokers []string, topic string) error {
	if optIn != kafkaIsolatedOptInToken {
		return fmt.Errorf("isolated Kafka test blocked: %s must equal %q", kafkaIsolatedOptInEnv, kafkaIsolatedOptInToken)
	}
	if len(brokers) == 0 {
		return fmt.Errorf("at least one isolated test Kafka broker is required")
	}
	for _, b := range brokers {
		host, port, err := net.SplitHostPort(strings.TrimSpace(b))
		if err != nil || host == "" || port == "" {
			return fmt.Errorf("invalid Kafka test broker %q", b)
		}
		lowerHost := strings.ToLower(host)
		if lowerHost != "127.0.0.1" && lowerHost != "localhost" && lowerHost != "::1" {
			return fmt.Errorf("Kafka test broker %q is not an isolated loopback target", b)
		}
	}
	lowerTopic := strings.ToLower(strings.TrimSpace(topic))
	if lowerTopic == "" || (!strings.Contains(lowerTopic, ".test.") && !strings.HasSuffix(lowerTopic, "_test") && !strings.HasPrefix(lowerTopic, "test.")) {
		return fmt.Errorf("Kafka test topic %q must be an explicit synthetic test topic (*.test.*, *_test, or test.*)", topic)
	}
	for _, forbidden := range []string{"prod", "staging", "stage", "live", "main"} {
		if strings.Contains(lowerTopic, forbidden) {
			return fmt.Errorf("Kafka test topic %q contains forbidden non-disposable segment %q", topic, forbidden)
		}
	}
	return nil
}

// verifyDualLivePGIdentity verifies BOTH live migrator and runtime PostgreSQL
// connections against current_database(), current_user, inet_server_port(), and
// shobj_description == 'eventworks_disposable_test_db' before any DROP SCHEMA (F04/F11).
//
// Server identity note (F11): in container port-forwarding setups (e.g. 127.0.0.1:55432 ->
// container:5432), inet_server_port() reports the container's internal listening port (5432),
// not the host forwarded port (55432), and inet_server_addr() reports the container bridge IP.
// Therefore dual-connection verification confirms BOTH connections reach the same server port
// & server address, the exact parsed *_test database name, the exact distinct migrator/runtime
// roles, and the disposable comment sentinel — paired with strict pre-connect pgxpool.ParseConfig
// host/port/no-fallback checks above.
func verifyDualLivePGIdentity(t *testing.T, ctx context.Context, migPool *pgxpool.Pool, runDSN string, target validatedPR05PGTarget) {
	t.Helper()
	checkConn := func(label string, pool *pgxpool.Pool, wantUser string) (string, int) {
		var actualDB, actualUser, srvAddr string
		var srvPort int
		var dbComment *string
		if err := pool.QueryRow(ctx, `
			SELECT current_database(), current_user, COALESCE(host(inet_server_addr()), ''), COALESCE(inet_server_port(), 0), shobj_description(oid, 'pg_database')
			FROM pg_database
			WHERE datname = current_database()`,
		).Scan(&actualDB, &actualUser, &srvAddr, &srvPort, &dbComment); err != nil {
			t.Fatalf("F04 verify live %s connection identity: %v", label, err)
		}
		if actualDB != target.Database || actualUser != wantUser || dbComment == nil || *dbComment != pgDisposableCommentTag {
			gotComment := "<nil>"
			if dbComment != nil {
				gotComment = *dbComment
			}
			t.Fatalf("F04 refused destructive reset (%s): db=%q (want %q), user=%q (want %q), comment=%q (want %q)",
				label, actualDB, target.Database, actualUser, wantUser, gotComment, pgDisposableCommentTag)
		}
		return srvAddr, srvPort
	}
	migAddr, migPort := checkConn("migrator", migPool, target.MigratorUser)
	rtPool, err := postgres.OpenPool(ctx, pgCfgFor(runDSN))
	if err != nil {
		t.Fatalf("F04 open runtime identity verification pool: %v", err)
	}
	rtAddr, rtPort := checkConn("runtime", rtPool, target.RuntimeUser)
	rtPool.Close()
	if migPort != rtPort || migAddr != rtAddr {
		t.Fatalf("F04/F11 refused destructive reset: live migrator server (%s:%d) != runtime server (%s:%d)",
			migAddr, migPort, rtAddr, rtPort)
	}
}

var errKafkaDialTargetRejected = errors.New("kafka test dial target rejected by isolated network policy")

// newIsolatedKafkaTestDialer constructs a test-only kgo dialer enforcing the
// approved isolated loopback network boundary on EVERY TCP dial attempt —
// including metadata-advertised broker addresses returned dynamically by Kafka
// Metadata responses (F11).
//
// When allowedTargets is non-empty, ONLY those exact approved loopback host:port
// endpoints may be dialed; every other address (external IP, non-loopback hostname,
// or unapproved local port) fails closed BEFORE any socket is opened.
func newIsolatedKafkaTestDialer(allowedTargets ...string) func(ctx context.Context, network, addr string) (net.Conn, error) {
	allowedPorts := make(map[string]struct{}, len(allowedTargets))
	for _, raw := range allowedTargets {
		h, p, err := net.SplitHostPort(strings.TrimSpace(raw))
		if err != nil || h == "" || p == "" {
			continue
		}
		allowedPorts[p] = struct{}{}
	}
	base := &net.Dialer{Timeout: 5 * time.Second}

	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(strings.TrimSpace(addr))
		if err != nil || host == "" || port == "" {
			return nil, fmt.Errorf("%w: invalid address %q", errKafkaDialTargetRejected, addr)
		}
		if len(allowedPorts) > 0 {
			if _, ok := allowedPorts[port]; !ok {
				return nil, fmt.Errorf("%w: endpoint %q port %s is not in approved isolated test allowlist", errKafkaDialTargetRejected, addr, port)
			}
		}
		if ip := net.ParseIP(host); ip != nil {
			if !ip.IsLoopback() {
				return nil, fmt.Errorf("%w: non-loopback IP %q forbidden", errKafkaDialTargetRejected, host)
			}
		} else {
			lowerHost := strings.ToLower(host)
			if lowerHost != "localhost" {
				return nil, fmt.Errorf("%w: non-loopback hostname %q forbidden", errKafkaDialTargetRejected, host)
			}
			ips, lErr := net.DefaultResolver.LookupIPAddr(ctx, host)
			if lErr != nil || len(ips) == 0 {
				return nil, fmt.Errorf("%w: failed to resolve loopback hostname %q", errKafkaDialTargetRejected, host)
			}
			for _, ipAddr := range ips {
				if !ipAddr.IP.IsLoopback() {
					return nil, fmt.Errorf("%w: hostname %q resolved to non-loopback IP %s", errKafkaDialTargetRejected, host, ipAddr.IP.String())
				}
			}
		}
		return base.DialContext(ctx, network, addr)
	}
}

// TestF11KafkaDialerRejectsMetadataAdvertisedEndpoints proves that the isolated
// Kafka test dialer blocks non-loopback IPs, non-loopback hostnames, unapproved
// loopback ports, AND dynamically metadata-advertised external broker addresses
// returned by a Kafka Metadata response for both Producer and test Consumer (F11).
func TestF11KafkaDialerRejectsMetadataAdvertisedEndpoints(t *testing.T) {
	dialer := newIsolatedKafkaTestDialer("127.0.0.1:19092")

	// 1. Direct dialer rejections (before any socket connection).
	for _, badAddr := range []string{
		"198.51.100.10:19092",
		"10.0.0.5:9092",
		"kafka.prod.invalid:19092",
		"127.0.0.1:29999",
		"[2001:db8::1]:19092",
		"bad-no-port",
	} {
		t.Run("direct_reject_"+badAddr, func(t *testing.T) {
			conn, err := dialer(context.Background(), "tcp", badAddr)
			if conn != nil {
				_ = conn.Close()
			}
			if !errors.Is(err, errKafkaDialTargetRejected) {
				t.Fatalf("dialer(%q) err = %v, want errKafkaDialTargetRejected", badAddr, err)
			}
		})
	}

	// 2. End-to-end Kafka Metadata advertisement test:
	// Start a minimal local TCP server on 127.0.0.1:<seedPort> that speaks just
	// enough Kafka wire protocol (ApiVersions v0 + Metadata v1) to advertise a
	// NON-APPROVED broker host "198.51.100.77:9092". Verify BOTH kafka.NewProducer
	// and test-only kgo consumer intercept and reject the advertised dial target!
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	seedAddr := ln.Addr().String()

	go serveMaliciousMetadataBroker(ln, "198.51.100.77", 9092)

	var interceptedNonApproved atomic.Int32
	baseDial := newIsolatedKafkaTestDialer(seedAddr)
	spyDial := func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, dErr := baseDial(ctx, network, addr)
		if errors.Is(dErr, errKafkaDialTargetRejected) && strings.Contains(addr, "198.51.100.77:9092") {
			interceptedNonApproved.Add(1)
		}
		return conn, dErr
	}

	prod, err := kafka.NewProducer(kafka.Config{
		Brokers:               []string{seedAddr},
		ClientID:              "ew-f11-meta-test",
		AllowedTopics:         []string{"eventworks.test.meta.v1"},
		DeliveryTimeout:       2 * time.Second,
		RequestTimeout:        1 * time.Second,
		RequestRetries:        0,
		MaxBufferedRecords:    4,
		MaxBufferedBytes:      1 << 20,
		MaxRecordValueBytes:   262144,
		MaxKeyBytes:           256,
		MaxProducerBatchBytes: 524288,
		RequireTLS:            false,
		AllowInsecureTestMode: true,
		Dialer:                spyDial,
	})
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	defer prod.Close()

	evID, _ := domain.ParseEventID("evt_f11_meta_0001")
	jID, _ := domain.ParseJobID("job_f11_meta_0001")
	rec, err := application.NewPublicationRecord(evID, jID, "eventworks.test.meta.v1", []byte("k1"),
		json.RawMessage(`{"event_id":"evt_f11_meta_0001","job_id":"job_f11_meta_0001","x":1}`), nil)
	if err != nil {
		t.Fatal(err)
	}
	pubCtx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	if _, pubErr := prod.Publish(pubCtx, rec); pubErr == nil {
		t.Fatal("expected publish to fail when broker metadata advertises non-approved 198.51.100.77:9092")
	} else {
		t.Logf("F11 producer publish err=%v intercepted=%d", pubErr, interceptedNonApproved.Load())
	}
	if interceptedNonApproved.Load() == 0 {
		t.Fatal("F11 expected isolated dialer to intercept metadata-advertised 198.51.100.77:9092 on Producer")
	}

	// Same isolation verification for test-only kgo consumer!
	beforeConsumer := interceptedNonApproved.Load()
	cons, err := kgo.NewClient(
		kgo.SeedBrokers(seedAddr),
		kgo.ConsumeTopics("eventworks.test.meta.v1"),
		kgo.Dialer(spyDial),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer cons.Close()
	cCtx, cCancel := context.WithTimeout(context.Background(), 1200*time.Millisecond)
	defer cCancel()
	_ = cons.PollFetches(cCtx)
	if interceptedNonApproved.Load() <= beforeConsumer {
		t.Fatal("F11 expected isolated dialer to intercept metadata-advertised 198.51.100.77:9092 on test Consumer")
	}
}

// serveMaliciousMetadataBroker responds to Kafka ApiVersions (key 18) and
// Metadata (key 3) requests on an isolated loopback socket using exact Kafka
// wire encoding (kmsg), advertising a non-approved broker host:port to prove
// F11 dialer enforcement for both Producer and test Consumer.
func serveMaliciousMetadataBroker(ln net.Listener, advHost string, advPort int32) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		go func(c net.Conn) {
			defer c.Close()
			for {
				var lenBuf [4]byte
				if _, err := io.ReadFull(c, lenBuf[:]); err != nil {
					return
				}
				msgLen := binary.BigEndian.Uint32(lenBuf[:])
				if msgLen < 8 || msgLen > 1<<20 {
					return
				}
				req := make([]byte, msgLen)
				if _, err := io.ReadFull(c, req); err != nil {
					return
				}
				apiKey := int16(binary.BigEndian.Uint16(req[0:2]))
				apiVer := int16(binary.BigEndian.Uint16(req[2:4]))
				corrID := int32(binary.BigEndian.Uint32(req[4:8]))
				var payload []byte
				switch apiKey {
				case 18: // ApiVersions (response header is always v0 without tag buffer per Kafka protocol)
					resp := kmsg.NewApiVersionsResponse()
					resp.Version = min(apiVer, 3)
					resp.ApiKeys = []kmsg.ApiVersionsResponseApiKey{
						{ApiKey: 0, MinVersion: 0, MaxVersion: 7},
						{ApiKey: 1, MinVersion: 0, MaxVersion: 7},
						{ApiKey: 2, MinVersion: 0, MaxVersion: 4},
						{ApiKey: 3, MinVersion: 1, MaxVersion: 5},
						{ApiKey: 18, MinVersion: 0, MaxVersion: 3},
						{ApiKey: 22, MinVersion: 0, MaxVersion: 1},
					}
					payload = resp.AppendTo(binary.BigEndian.AppendUint32(nil, uint32(corrID)))
				case 3: // Metadata
					resp := kmsg.NewMetadataResponse()
					resp.Version = apiVer
					resp.ControllerID = 1
					resp.Brokers = []kmsg.MetadataResponseBroker{{
						NodeID: 1,
						Host:   advHost,
						Port:   advPort,
					}}
					topicName := "eventworks.test.meta.v1"
					resp.Topics = []kmsg.MetadataResponseTopic{{
						Topic: &topicName,
						Partitions: []kmsg.MetadataResponseTopicPartition{{
							Partition: 0,
							Leader:    1,
							Replicas:  []int32{1},
							ISR:       []int32{1},
						}},
					}}
					hdr := binary.BigEndian.AppendUint32(nil, uint32(corrID))
					if resp.IsFlexible() {
						hdr = append(hdr, 0) // empty response header v1 tagged fields
					}
					payload = resp.AppendTo(hdr)
				default:
					return
				}
				var outLen [4]byte
				binary.BigEndian.PutUint32(outLen[:], uint32(len(payload)))
				if _, err := c.Write(outLen[:]); err != nil {
					return
				}
				if _, err := c.Write(payload); err != nil {
					return
				}
			}
		}(conn)
	}
}

func TestF04IntegrationTestIsolationGuards(t *testing.T) {
	validMig := "postgres://ew_migrator:pw@127.0.0.1:55432/eventworks_test?sslmode=disable"
	validRun := "postgres://ew_runtime:pw@127.0.0.1:55432/eventworks_test?sslmode=disable"

	if _, err := validatePR05PGIsolation(pgDestructiveOptInToken, validMig, validRun, "ew_runtime"); err != nil {
		t.Fatalf("valid PG isolation config rejected: %v", err)
	}
	pgNegCases := []struct {
		name  string
		optIn string
		mig   string
		run   string
		role  string
	}{
		{"missing_opt_in", "", validMig, validRun, "ew_runtime"},
		{"prod_db_name", pgDestructiveOptInToken, "postgres://ew_migrator:pw@127.0.0.1:55432/eventworks_prod_test?sslmode=disable", "postgres://ew_runtime:pw@127.0.0.1:55432/eventworks_prod_test?sslmode=disable", "ew_runtime"},
		{"query_override_dbname", pgDestructiveOptInToken, "postgres://ew_migrator:pw@127.0.0.1:55432/eventworks_test?dbname=eventworks&sslmode=disable", validRun, "ew_runtime"},
		{"multihost_fallback", pgDestructiveOptInToken, "postgres://ew_migrator:pw@127.0.0.1:55432,127.0.0.1:55433/eventworks_test?sslmode=disable", validRun, "ew_runtime"},
		{"same_role", pgDestructiveOptInToken, validMig, validMig, "ew_migrator"},
		{"mismatched_port", pgDestructiveOptInToken, "postgres://ew_migrator:pw@127.0.0.1:5432/eventworks_test?sslmode=disable", validRun, "ew_runtime"},
		{"role_mismatch", pgDestructiveOptInToken, validMig, validRun, "other_role"},
	}
	for _, tc := range pgNegCases {
		t.Run("pg_"+tc.name, func(t *testing.T) {
			if _, err := validatePR05PGIsolation(tc.optIn, tc.mig, tc.run, tc.role); err == nil {
				t.Fatalf("F04 PG guard failed to reject %s", tc.name)
			}
		})
	}

	if err := validatePR05KafkaIsolation(kafkaIsolatedOptInToken, []string{"127.0.0.1:19092"}, "eventworks.test.processed.v1"); err != nil {
		t.Fatalf("valid Kafka isolation config rejected: %v", err)
	}
	kafkaNegCases := []struct {
		name    string
		optIn   string
		brokers []string
		topic   string
	}{
		{"missing_opt_in", "", []string{"127.0.0.1:19092"}, "eventworks.test.processed.v1"},
		{"remote_broker_rejected", kafkaIsolatedOptInToken, []string{"kafka.prod.internal:9093"}, "eventworks.test.processed.v1"},
		{"non_test_topic_rejected", kafkaIsolatedOptInToken, []string{"127.0.0.1:19092"}, "eventworks.orders.v1"},
		{"prod_topic_segment_rejected", kafkaIsolatedOptInToken, []string{"127.0.0.1:19092"}, "eventworks.prod.test.v1"},
		{"empty_brokers", kafkaIsolatedOptInToken, nil, "eventworks.test.processed.v1"},
	}
	for _, tc := range kafkaNegCases {
		t.Run("kafka_"+tc.name, func(t *testing.T) {
			if err := validatePR05KafkaIsolation(tc.optIn, tc.brokers, tc.topic); err == nil {
				t.Fatalf("F04 Kafka guard failed to reject %s", tc.name)
			}
		})
	}
}
