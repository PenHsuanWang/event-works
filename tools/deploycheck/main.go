// Command deploycheck implements the structural EW-PR07 effective release
// preflight and offline conformance validator (Decisions X & Y; F03-A, F06-A, F06-B, F06-C).
//
// Strict mode & artifact binding semantics (F06-B & F06-C):
//   - Default mode (effective release preflight): requires at least one explicitly
//     selected deployment artifact (Compose or Kubernetes); NEVER injects synthetic
//     env values; binds validation to the actual Compose-mounted configuration file
//     and actual Kubernetes ConfigMap referenced by the Deployment (verifying
//     digest consistency when --config is also supplied); NEVER prints raw resolved
//     Compose YAML/JSON or secrets on failure.
//   - --offline-conformance: permits synthetic non-secret interpolation values
//     exclusively for offline repository conformance tests (never live qualification).
//   - Local preflight validates manifest Secret references (non-optional secretKeyRef
//     and Secret volumes) and local Compose bind sources, NOT live Kubernetes cluster
//     Secret existence or live cluster admission.
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

var (
	digestRE      = regexp.MustCompile(`@sha256:[0-9a-f]{64}$`)
	sha40RE       = regexp.MustCompile(`^[0-9a-f]{40}$`)
	rfc3339RE     = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$`)
	placeholderRE = regexp.MustCompile(`(?i)example\.invalid|CHANGE_ME|REPLACE_ME|ghcr\.io/OWNER/`)
	rfc5737RE     = regexp.MustCompile(`(192\.0\.2\.|198\.51\.100\.|203\.0\.113\.)`)
)

// Explicit allowed Kubernetes (apiVersion, kind) topology for EventWorks (F06-C).
var allowedK8sAppResources = map[string]bool{
	"v1/Namespace":                       true,
	"v1/ServiceAccount":                  true,
	"v1/ConfigMap":                       true,
	"v1/Service":                         true,
	"apps/v1/Deployment":                 true,
	"networking.k8s.io/v1/NetworkPolicy": true,
	"networking.k8s.io/v1/Ingress":       true,
}

var allowedK8sMigrateResources = map[string]bool{
	"v1/Namespace":                       true,
	"v1/ServiceAccount":                  true,
	"v1/ConfigMap":                       true,
	"batch/v1/Job":                       true,
	"networking.k8s.io/v1/NetworkPolicy": true,
}

type stringList []string

func (s *stringList) String() string { return strings.Join(*s, ",") }
func (s *stringList) Set(v string) error {
	*s = append(*s, v)
	return nil
}

// Options configures one deploycheck invocation.
type Options struct {
	OfflineConformance  bool
	ConfigFile          string
	ComposeFiles        []string
	ComposeMigrateFiles []string
	RenderedManifests   string
	MigrateManifests    string
	Env                 map[string]string
}

type effectiveConfigSummary struct {
	CanonicalDigest    string
	ShutdownTimeoutSec int
	NeedsCertMount     bool
	CertFiles          []string
	DiagAddr           string
	DiagPort           int
	DiagLoopback       bool
	DiagTLSCertFile    string
	DiagTLSKeyFile     string
	DiagBearerTokenEnv string
}

type composeDoc struct {
	Services map[string]composeService `json:"services"`
}

type composeService struct {
	Image           string             `json:"image"`
	Build           json.RawMessage    `json:"build"`
	Entrypoint      any                `json:"entrypoint"`
	Command         any                `json:"command"`
	Restart         string             `json:"restart"`
	User            string             `json:"user"`
	ReadOnly        bool               `json:"read_only"`
	Privileged      bool               `json:"privileged"`
	NetworkMode     string             `json:"network_mode"`
	CapDrop         []string           `json:"cap_drop"`
	SecurityOpt     []string           `json:"security_opt"`
	StopGracePeriod any                `json:"stop_grace_period"`
	Environment     map[string]*string `json:"environment"`
	Volumes         []composeVolume    `json:"volumes"`
	Secrets         []any              `json:"secrets"`
}

type composeVolume struct {
	Type     string `json:"type"`
	Source   string `json:"source"`
	Target   string `json:"target"`
	ReadOnly bool   `json:"read_only"`
}

// Validate executes full structural effective release preflight or explicit offline conformance.
func Validate(opts Options) (string, error) {
	lookup := func(k string) string {
		if opts.Env != nil {
			return opts.Env[k]
		}
		return os.Getenv(k)
	}

	// 1. Authoritative digest-pinned base and single application image identity (F03-A).
	builderImg := strings.TrimSpace(lookup("GO_BUILDER_IMAGE"))
	runtimeImg := strings.TrimSpace(lookup("RUNTIME_BASE_IMAGE"))
	appImg := strings.TrimSpace(lookup("APP_IMAGE"))
	ewImg := strings.TrimSpace(lookup("EVENTWORKS_IMAGE"))
	buildVer := strings.TrimSpace(lookup("BUILD_VERSION"))
	gitCommit := strings.TrimSpace(lookup("GIT_COMMIT"))
	buildTime := strings.TrimSpace(lookup("BUILD_TIME"))

	if builderImg == "" || !digestRE.MatchString(builderImg) {
		return "", fmt.Errorf("GO_BUILDER_IMAGE must be pinned to an immutable @sha256:<64hex> digest")
	}
	if runtimeImg == "" || !digestRE.MatchString(runtimeImg) {
		return "", fmt.Errorf("RUNTIME_BASE_IMAGE must be pinned to an immutable @sha256:<64hex> digest")
	}
	if appImg == "" || !digestRE.MatchString(appImg) || placeholderRE.MatchString(appImg) {
		return "", fmt.Errorf("APP_IMAGE must be an immutable non-placeholder registry manifest @sha256:<64hex> digest")
	}
	if ewImg != "" && ewImg != appImg {
		return "", fmt.Errorf("conflicting application image references: APP_IMAGE != EVENTWORKS_IMAGE")
	}
	if buildVer == "" || buildVer == "dev" {
		return "", fmt.Errorf("BUILD_VERSION must be an explicit non-dev release identifier")
	}
	if !sha40RE.MatchString(gitCommit) {
		return "", fmt.Errorf("GIT_COMMIT must be a 40-character lowercase git SHA")
	}
	if !rfc3339RE.MatchString(buildTime) {
		return "", fmt.Errorf("BUILD_TIME must be RFC3339 UTC (YYYY-MM-DDTHH:MM:SSZ)")
	}

	// 2. Prevent empty effective preflight PASS without any selected deployment artifact (F06-C).
	hasDeploymentArtifacts := len(opts.ComposeFiles) > 0 ||
		len(opts.ComposeMigrateFiles) > 0 ||
		opts.RenderedManifests != "" ||
		opts.MigrateManifests != ""

	if !opts.OfflineConformance && !hasDeploymentArtifacts {
		return "", errors.New("effective release preflight requires at least one deployment artifact (--compose-file, --compose-migrate, --rendered-manifests, or --migrate-manifests); image metadata alone is insufficient")
	}

	// 3. Parse optional external --config (used to cross-check actual mounted/ConfigMap config!).
	var explicitCfg *effectiveConfigSummary
	if opts.ConfigFile != "" {
		rawCfg, err := os.ReadFile(opts.ConfigFile)
		if err != nil {
			return "", fmt.Errorf("read config file: %w", err)
		}
		parsed, err := inspectBusinessConfigJSON(rawCfg)
		if err != nil {
			return "", fmt.Errorf("business config: %w", err)
		}
		explicitCfg = &parsed
	}

	var validatedScopes []string
	var configDigests []string

	// 4. Validate effective Compose stacks structurally via `docker compose config --format json`.
	if len(opts.ComposeFiles) > 0 {
		cfgDigest, err := validateComposeStack(opts, lookup, "eventworks", opts.ComposeFiles, appImg, explicitCfg)
		if err != nil {
			return "", err
		}
		validatedScopes = append(validatedScopes, "compose_runtime")
		if cfgDigest != "" {
			configDigests = append(configDigests, "compose_runtime="+cfgDigest)
		}
	}
	if len(opts.ComposeMigrateFiles) > 0 {
		if _, err := validateComposeStack(opts, lookup, "eventworks-migrate", opts.ComposeMigrateFiles, appImg, nil); err != nil {
			return "", err
		}
		validatedScopes = append(validatedScopes, "compose_migrate")
	}

	// 5. Validate rendered Kubernetes application manifests structurally (F06-B & F06-C).
	//    NEVER bypass validation on an empty manifest file!
	if opts.RenderedManifests != "" {
		raw, err := os.ReadFile(opts.RenderedManifests)
		if err != nil {
			return "", fmt.Errorf("read rendered manifests: %w", err)
		}
		appDocs, err := parseYAMLDocuments(string(raw))
		if err != nil {
			return "", fmt.Errorf("parse rendered manifests YAML: %w", err)
		}
		if len(appDocs) == 0 {
			return "", errors.New("rendered application manifests file is empty (0 YAML documents)")
		}
		k8sDigest, err := validateK8sAppManifests(appDocs, appImg, explicitCfg)
		if err != nil {
			return "", err
		}
		validatedScopes = append(validatedScopes, "k8s_app")
		if k8sDigest != "" {
			configDigests = append(configDigests, "k8s_app="+k8sDigest)
		}
	}

	// 6. Validate rendered Kubernetes Migration Job manifests structurally (F06-B & F06-C).
	if opts.MigrateManifests != "" {
		raw, err := os.ReadFile(opts.MigrateManifests)
		if err != nil {
			return "", fmt.Errorf("read migrate manifests: %w", err)
		}
		migDocs, err := parseYAMLDocuments(string(raw))
		if err != nil {
			return "", fmt.Errorf("parse migrate manifests YAML: %w", err)
		}
		if len(migDocs) == 0 {
			return "", errors.New("rendered migration manifests file is empty (0 YAML documents)")
		}
		if err := validateK8sMigrateManifests(migDocs, appImg); err != nil {
			return "", err
		}
		validatedScopes = append(validatedScopes, "k8s_migrate")
	}

	if len(validatedScopes) == 0 {
		// Reachable only in explicit --offline-conformance mode with no deployment artifacts.
		if explicitCfg != nil {
			validatedScopes = append(validatedScopes, "config_only")
			configDigests = append(configDigests, "config="+explicitCfg.CanonicalDigest)
		} else {
			validatedScopes = append(validatedScopes, "image_metadata_only")
		}
	}

	modeLabel := "EFFECTIVE_RELEASE_PREFLIGHT"
	if opts.OfflineConformance {
		modeLabel = "OFFLINE_CONFORMANCE_ONLY"
	}
	digestNote := "none"
	if len(configDigests) > 0 {
		digestNote = strings.Join(configDigests, ",")
	}
	return fmt.Sprintf("PREFLIGHT PASS [%s]: scope=[%s] app_image=%s config_digests=[%s] (note: live Kubernetes Secret objects and cluster admission require live deployment verification)",
		modeLabel, strings.Join(validatedScopes, ","), appImg, digestNote), nil
}

func inspectBusinessConfigJSON(raw []byte) (effectiveConfigSummary, error) {
	if placeholderRE.Match(raw) {
		return effectiveConfigSummary{}, errors.New("contains unresolved placeholder endpoints or secrets")
	}
	var root map[string]any
	if err := json.Unmarshal(raw, &root); err != nil {
		return effectiveConfigSummary{}, fmt.Errorf("invalid JSON: %w", err)
	}
	if root == nil {
		return effectiveConfigSummary{}, errors.New("business config JSON must be an object")
	}
	canonicalBytes, err := json.Marshal(root)
	if err != nil {
		return effectiveConfigSummary{}, fmt.Errorf("canonicalize config JSON: %w", err)
	}
	sum := sha256.Sum256(canonicalBytes)

	res := effectiveConfigSummary{
		CanonicalDigest:    "sha256:" + hex.EncodeToString(sum[:]),
		ShutdownTimeoutSec: 25,
	}

	checkTLSObj := func(section string) error {
		obj, ok := root[section].(map[string]any)
		if !ok {
			return nil
		}
		if v, exists := obj["require_tls"]; exists {
			if b, ok := v.(bool); ok && !b {
				return fmt.Errorf("%s.require_tls=false is forbidden in governed release", section)
			}
		}
		if v, exists := obj["allow_insecure_test_mode"]; exists {
			if b, ok := v.(bool); ok && b {
				return fmt.Errorf("%s.allow_insecure_test_mode=true is forbidden in governed release", section)
			}
		}
		for _, k := range []string{"ca_cert_file", "tls_cert_file", "tls_key_file", "client_cert_file", "client_key_file"} {
			if s, ok := obj[k].(string); ok && strings.TrimSpace(s) != "" {
				if strings.Contains(s, "..") {
					return fmt.Errorf("%s.%s contains parent traversal", section, k)
				}
				res.NeedsCertMount = true
				cleanFile := filepath.Clean(strings.TrimSpace(s))
				if !slices.Contains(res.CertFiles, cleanFile) {
					res.CertFiles = append(res.CertFiles, cleanFile)
				}
			}
		}
		return nil
	}
	for _, sec := range []string{"postgres", "kafka", "telemetry", "auth", "diagnostics"} {
		if err := checkTLSObj(sec); err != nil {
			return effectiveConfigSummary{}, err
		}
	}

	if rt, ok := root["runtime"].(map[string]any); ok {
		if v, exists := rt["shutdown_timeout_seconds"]; exists {
			f, ok := v.(float64)
			if !ok || f < 5 || f > 300 || f != float64(int(f)) {
				return effectiveConfigSummary{}, fmt.Errorf("runtime.shutdown_timeout_seconds out of bounds [5, 300]")
			}
			res.ShutdownTimeoutSec = int(f)
		}
	}

	if pipes, ok := root["pipelines"].([]any); ok {
		for _, p := range pipes {
			pm, ok := p.(map[string]any)
			if !ok {
				continue
			}
			for _, sf := range []string{"input_schema_file", "output_schema_file"} {
				if s, ok := pm[sf].(string); ok && strings.TrimSpace(s) != "" {
					if strings.Contains(s, "..") {
						return effectiveConfigSummary{}, fmt.Errorf("pipeline %s uses relative parent traversal (..)", sf)
					}
				}
			}
		}
	}

	if diag, ok := root["diagnostics"].(map[string]any); ok {
		if addr, ok := diag["addr"].(string); ok && strings.TrimSpace(addr) != "" {
			res.DiagAddr = strings.TrimSpace(addr)
			host, portStr, err := net.SplitHostPort(res.DiagAddr)
			if err != nil {
				return effectiveConfigSummary{}, fmt.Errorf("diagnostics.addr %q is not host:port", res.DiagAddr)
			}
			pNum, err := strconv.Atoi(portStr)
			if err != nil || pNum < 1 || pNum > 65535 {
				return effectiveConfigSummary{}, fmt.Errorf("diagnostics.addr port invalid")
			}
			res.DiagPort = pNum
			res.DiagLoopback = host == "127.0.0.1" || host == "localhost" || host == "::1"
			res.DiagTLSCertFile, _ = diag["tls_cert_file"].(string)
			res.DiagTLSKeyFile, _ = diag["tls_key_file"].(string)
			res.DiagBearerTokenEnv, _ = diag["bearer_token_env"].(string)

			if !res.DiagLoopback {
				if strings.TrimSpace(res.DiagTLSCertFile) == "" || strings.TrimSpace(res.DiagTLSKeyFile) == "" || strings.TrimSpace(res.DiagBearerTokenEnv) == "" {
					return effectiveConfigSummary{}, fmt.Errorf("non-loopback diagnostics.addr requires tls_cert_file, tls_key_file, and bearer_token_env")
				}
			}
		}
	}

	return res, nil
}

func validateComposeStack(
	opts Options,
	lookup func(string) string,
	expectedService string,
	files []string,
	appImg string,
	explicitCfg *effectiveConfigSummary,
) (string, error) {
	var args []string
	args = append(args, "compose")
	for _, cf := range files {
		raw, err := os.ReadFile(cf)
		if err != nil {
			return "", fmt.Errorf("read compose file %s: %w", cf, err)
		}
		if hasRawComposeBuild(string(raw)) {
			return "", fmt.Errorf("release compose file %s contains 'build:'; release must consume single APP_IMAGE without implicit rebuild", filepath.Base(cf))
		}
		args = append(args, "-f", cf)
	}
	args = append(args, "config", "--format", "json")

	if _, err := exec.LookPath("docker"); err != nil {
		return "", errors.New("docker compose CLI is required to resolve effective release Compose configuration")
	}

	cmdEnv := buildComposeEnv(opts, lookup, appImg)
	cmd := exec.Command("docker", args...)
	cmd.Env = cmdEnv
	out, err := cmd.Output()
	if err != nil {
		// F06-B: NEVER echo raw resolved Compose output or stderr containing secret env values!
		return "", fmt.Errorf("docker compose config failed for %s stack (missing required effective env vars or invalid compose syntax; run in effective mode with all required env variables set)", expectedService)
	}

	var doc composeDoc
	if err := json.Unmarshal(out, &doc); err != nil {
		return "", fmt.Errorf("parse resolved %s compose JSON: %w", expectedService, err)
	}

	if len(doc.Services) != 1 {
		return "", fmt.Errorf("resolved %s compose stack must declare exactly 1 service (found %d)", expectedService, len(doc.Services))
	}
	svc, ok := doc.Services[expectedService]
	if !ok {
		return "", fmt.Errorf("resolved compose stack missing expected service %q", expectedService)
	}
	if len(svc.Build) > 0 && string(svc.Build) != "null" {
		return "", fmt.Errorf("resolved %s compose service contains forbidden 'build' configuration", expectedService)
	}
	if svc.Image != appImg {
		return "", fmt.Errorf("resolved %s compose image does not match authoritative APP_IMAGE", expectedService)
	}
	if svc.User != "65532:65532" {
		return "", fmt.Errorf("resolved %s compose user must be 65532:65532 (got %q)", expectedService, svc.User)
	}
	if !svc.ReadOnly {
		return "", fmt.Errorf("resolved %s compose service must set read_only=true", expectedService)
	}
	if svc.Privileged || strings.EqualFold(svc.NetworkMode, "host") {
		return "", fmt.Errorf("resolved %s compose service contains forbidden privileged or host networking", expectedService)
	}
	if !slices.Contains(svc.CapDrop, "ALL") {
		return "", fmt.Errorf("resolved %s compose service must drop ALL capabilities", expectedService)
	}
	if !slices.Contains(svc.SecurityOpt, "no-new-privileges:true") {
		return "", fmt.Errorf("resolved %s compose service must enable no-new-privileges:true", expectedService)
	}

	// Validate effective Compose entrypoint independently of command (F06-D).
	epTokens, err := parseComposeCommand(svc.Entrypoint)
	if err != nil {
		return "", fmt.Errorf("resolved %s compose entrypoint invalid: %w", expectedService, err)
	}
	cmdTokens, err := parseComposeCommand(svc.Command)
	if err != nil {
		return "", fmt.Errorf("resolved %s compose command invalid: %w", expectedService, err)
	}

	composeMountTargets := make([]string, 0, len(svc.Volumes))
	for _, v := range svc.Volumes {
		if strings.TrimSpace(v.Target) != "" {
			composeMountTargets = append(composeMountTargets, v.Target)
		}
	}

	findReadOnlyMount := func(containerPath string) (composeVolume, bool) {
		cleanTarget := filepath.Clean(containerPath)
		for _, v := range svc.Volumes {
			vt := filepath.Clean(v.Target)
			if (vt == cleanTarget || strings.HasPrefix(cleanTarget, vt+"/")) && v.ReadOnly {
				return v, true
			}
		}
		return composeVolume{}, false
	}

	resolveHostPathForMount := func(v composeVolume, containerPath string) string {
		vt := filepath.Clean(v.Target)
		ct := filepath.Clean(containerPath)
		if vt == ct {
			return v.Source
		}
		rel := strings.TrimPrefix(ct, vt+"/")
		return filepath.Join(v.Source, rel)
	}

	if expectedService == "eventworks" {
		if err := validateComposeEntrypointAndCommand(epTokens, cmdTokens, false); err != nil {
			return "", fmt.Errorf("resolved eventworks compose entrypoint/command: %w", err)
		}
		for k := range svc.Environment {
			if k == "EVENTWORKS_MIGRATOR_DSN" {
				return "", errors.New("resolved runtime compose service must not receive EVENTWORKS_MIGRATOR_DSN")
			}
		}
		if err := checkComposeSecretsIsolation(svc.Secrets, false); err != nil {
			return "", err
		}

		// Determine effective runtime configuration bound to this Compose stack (F06-C).
		effCfg := effectiveConfigSummary{ShutdownTimeoutSec: 25}
		cfgPath := ""
		businessEnabled := false
		if envPtr, ok := svc.Environment["EVENTWORKS_BUSINESS_ENABLED"]; ok && envPtr != nil && strings.EqualFold(strings.TrimSpace(*envPtr), "true") {
			businessEnabled = true
		}

		if businessEnabled {
			cfgFilePtr, ok := svc.Environment["EVENTWORKS_CONFIG_FILE"]
			if !ok || cfgFilePtr == nil || strings.TrimSpace(*cfgFilePtr) == "" {
				return "", errors.New("resolved business compose service missing EVENTWORKS_CONFIG_FILE")
			}
			cfgPath = strings.TrimSpace(*cfgFilePtr)
			cfgVol, foundCfgMount := findReadOnlyMount(cfgPath)
			if !foundCfgMount {
				return "", fmt.Errorf("resolved business compose service missing read-only mount covering EVENTWORKS_CONFIG_FILE (%s)", cfgPath)
			}
			schemasVol, foundSchemas := findReadOnlyMount("/etc/eventworks/schemas")
			if !foundSchemas {
				return "", errors.New("resolved business compose service missing read-only /etc/eventworks/schemas mount")
			}

			hostCfgPath := resolveHostPathForMount(cfgVol, cfgPath)
			isSyntheticOffline := opts.OfflineConformance && hostCfgPath == "/tmp/offline-conformance-config.json"

			if !opts.OfflineConformance || !isSyntheticOffline {
				fi, statErr := os.Stat(hostCfgPath)
				if statErr != nil {
					return "", fmt.Errorf("actual compose-mounted config source %q missing or unreadable: %w", hostCfgPath, statErr)
				}
				if fi.IsDir() {
					return "", fmt.Errorf("actual compose-mounted config source %q is a directory, expected regular JSON file", hostCfgPath)
				}
				actualBytes, readErr := os.ReadFile(hostCfgPath)
				if readErr != nil {
					return "", fmt.Errorf("read actual compose-mounted config %q: %w", hostCfgPath, readErr)
				}
				parsedActual, parseErr := inspectBusinessConfigJSON(actualBytes)
				if parseErr != nil {
					return "", fmt.Errorf("actual compose-mounted config (%s): %w", filepath.Base(hostCfgPath), parseErr)
				}
				if explicitCfg != nil && parsedActual.CanonicalDigest != explicitCfg.CanonicalDigest {
					return "", fmt.Errorf("conflicting configuration: --config digest (%s) != actual compose-mounted config digest (%s)",
						explicitCfg.CanonicalDigest, parsedActual.CanonicalDigest)
				}
				effCfg = parsedActual
			} else if explicitCfg != nil {
				effCfg = *explicitCfg
			}

			// Verify local schemas bind mount source exists in effective mode.
			if !opts.OfflineConformance && schemasVol.Source != "" {
				sfi, sErr := os.Stat(schemasVol.Source)
				if sErr != nil || !sfi.IsDir() {
					return "", fmt.Errorf("compose schemas bind source %q must be an existing readable directory", schemasVol.Source)
				}
			}
		} else if explicitCfg != nil {
			effCfg = *explicitCfg
		}

		if err := checkOverlappingMounts(composeMountTargets, protectedMountPaths(cfgPath, effCfg)); err != nil {
			return "", fmt.Errorf("resolved eventworks compose mounts: %w", err)
		}

		// Validate grace period, TLS/CA mounts, and diagnostics against the ACTUAL effective config!
		minGraceSec := effCfg.ShutdownTimeoutSec + 10
		graceSec, err := parseComposeGraceSeconds(svc.StopGracePeriod)
		if err != nil {
			return "", fmt.Errorf("resolved eventworks compose stop_grace_period invalid: %w", err)
		}
		if graceSec < minGraceSec {
			return "", fmt.Errorf("resolved eventworks compose stop_grace_period (%ds) < required %ds (actual shutdown_timeout_seconds=%ds + 10s)",
				graceSec, minGraceSec, effCfg.ShutdownTimeoutSec)
		}

		if effCfg.NeedsCertMount {
			for _, certFile := range effCfg.CertFiles {
				certVol, ok := findReadOnlyMount(certFile)
				if !ok {
					return "", fmt.Errorf("actual runtime config references TLS/CA file %s but resolved compose service has no read-only mount covering it", certFile)
				}
				if !opts.OfflineConformance && certVol.Source != "" {
					hostCertPath := resolveHostPathForMount(certVol, certFile)
					if _, statErr := os.Stat(hostCertPath); statErr != nil {
						return "", fmt.Errorf("compose TLS/CA bind source %q missing or unreadable: %w", hostCertPath, statErr)
					}
				}
			}
		}

		if effCfg.DiagBearerTokenEnv != "" {
			if v, ok := svc.Environment[effCfg.DiagBearerTokenEnv]; !ok || v == nil || strings.TrimSpace(*v) == "" {
				return "", fmt.Errorf("diagnostics requires %s in resolved compose service environment", effCfg.DiagBearerTokenEnv)
			}
		}
		return effCfg.CanonicalDigest, nil
	}

	if expectedService == "eventworks-migrate" {
		if err := validateComposeEntrypointAndCommand(epTokens, cmdTokens, true); err != nil {
			return "", fmt.Errorf("resolved eventworks-migrate compose entrypoint/command: %w", err)
		}
		if err := checkOverlappingMounts(composeMountTargets, protectedMountPaths("", effectiveConfigSummary{})); err != nil {
			return "", fmt.Errorf("resolved eventworks-migrate compose mounts: %w", err)
		}
		if svc.Restart != "" && svc.Restart != "no" {
			return "", fmt.Errorf("resolved eventworks-migrate compose restart must be \"no\" (got %q)", svc.Restart)
		}
		graceSec, err := parseComposeGraceSeconds(svc.StopGracePeriod)
		if err != nil {
			return "", fmt.Errorf("resolved eventworks-migrate compose stop_grace_period invalid: %w", err)
		}
		if graceSec < 35 {
			return "", fmt.Errorf("resolved eventworks-migrate compose stop_grace_period (%ds) < required 35s", graceSec)
		}
		for k := range svc.Environment {
			if k == "EVENTWORKS_DATABASE_DSN" || strings.HasPrefix(k, "EVENTWORKS_KAFKA_") ||
				k == "EVENTWORKS_CURSOR_HMAC_SECRET" || strings.HasPrefix(k, "EVENTWORKS_DIAGNOSTICS_") {
				return "", fmt.Errorf("resolved migration compose service leaks forbidden runtime/ops env %q", k)
			}
		}
		if err := checkComposeSecretsIsolation(svc.Secrets, true); err != nil {
			return "", err
		}
		if _, ok := svc.Environment["EVENTWORKS_MIGRATOR_DSN"]; !ok {
			return "", errors.New("resolved migration compose service missing EVENTWORKS_MIGRATOR_DSN")
		}
		if !opts.OfflineConformance {
			for _, v := range svc.Volumes {
				if v.Type == "bind" && v.Source != "" {
					if _, statErr := os.Stat(v.Source); statErr != nil {
						return "", fmt.Errorf("migration compose bind source %q missing or unreadable: %w", v.Source, statErr)
					}
				}
			}
		}
	}

	return "", nil
}

func checkComposeSecretsIsolation(secrets []any, isMigrate bool) error {
	for _, s := range secrets {
		var name string
		switch x := s.(type) {
		case string:
			name = x
		case map[string]any:
			name = strField(x, "source")
		}
		low := strings.ToLower(name)
		if isMigrate && (strings.Contains(low, "runtime") || strings.Contains(low, "kafka") || strings.Contains(low, "diagnostics")) {
			return fmt.Errorf("migration compose service references forbidden secret %q", name)
		}
		if !isMigrate && strings.Contains(low, "migrator") {
			return fmt.Errorf("runtime compose service references forbidden migrator secret %q", name)
		}
	}
	return nil
}

func parseComposeCommand(raw any) ([]string, error) {
	if raw == nil {
		return nil, nil
	}
	switch v := raw.(type) {
	case string:
		return strings.Fields(v), nil
	case []any:
		out := make([]string, 0, len(v))
		for _, item := range v {
			s, ok := item.(string)
			if !ok {
				return nil, fmt.Errorf("non-string command token %T", item)
			}
			out = append(out, s)
		}
		return out, nil
	default:
		return nil, fmt.Errorf("unexpected command type %T", raw)
	}
}

func validateRuntimeCommandTokens(tokens []string) error {
	if len(tokens) == 0 {
		return nil
	}
	// Runtime server uses no-argument entrypoint; reject shells or `migrate`.
	first := filepath.Base(tokens[0])
	if first == "sh" || first == "bash" || first == "dash" || first == "ash" {
		return fmt.Errorf("shell command %q is forbidden for EventWorks runtime", tokens[0])
	}
	for _, tok := range tokens {
		if tok == "migrate" {
			return errors.New("runtime workload must not invoke 'migrate' subcommand")
		}
	}
	if len(tokens) == 1 && first == "eventworks" {
		return nil
	}
	return fmt.Errorf("unexpected runtime command/args %v (runtime must invoke EventWorks with no subcommand)", tokens)
}

func validateMigrateCommandTokens(tokens []string) error {
	if len(tokens) == 1 && tokens[0] == "migrate" {
		return nil
	}
	if len(tokens) == 2 && filepath.Base(tokens[0]) == "eventworks" && tokens[1] == "migrate" {
		return nil
	}
	return fmt.Errorf("migration workload must invoke 'migrate' subcommand only (got %v)", tokens)
}

// validateComposeEntrypointAndCommand validates effective Compose entrypoint
// independently of command so an entrypoint override (e.g. /bin/sh or migrate)
// cannot bypass command checks (F06-D).
func validateComposeEntrypointAndCommand(entrypoint, cmd []string, isMigrate bool) error {
	if len(entrypoint) > 0 {
		bin := filepath.Base(entrypoint[0])
		if bin != "eventworks" {
			return fmt.Errorf("entrypoint %q is forbidden (must be empty or EventWorks binary)", entrypoint[0])
		}
		if !isMigrate {
			if len(entrypoint) > 1 {
				return fmt.Errorf("runtime entrypoint must not pass extra args %v", entrypoint[1:])
			}
			if len(cmd) > 0 {
				return fmt.Errorf("runtime command must be empty when entrypoint is set (got %v)", cmd)
			}
			return nil
		}
		// Migrate service with explicit EventWorks entrypoint: combined trailing args must be ["migrate"].
		combinedArgs := append(append([]string(nil), entrypoint[1:]...), cmd...)
		if len(combinedArgs) != 1 || combinedArgs[0] != "migrate" {
			return fmt.Errorf("migration entrypoint+command must invoke 'migrate' only (got entrypoint=%v command=%v)", entrypoint, cmd)
		}
		return nil
	}
	if isMigrate {
		return validateMigrateCommandTokens(cmd)
	}
	return validateRuntimeCommandTokens(cmd)
}

func protectedMountPaths(configFilePath string, cfg effectiveConfigSummary) []string {
	paths := []string{
		"/etc/eventworks",
		"/etc/eventworks/config",
		"/etc/eventworks/schemas",
		"/etc/eventworks/certs",
	}
	if strings.TrimSpace(configFilePath) != "" {
		paths = append(paths, filepath.Clean(configFilePath))
	}
	for _, f := range cfg.CertFiles {
		if strings.TrimSpace(f) != "" {
			paths = append(paths, filepath.Clean(f))
		}
	}
	for _, f := range []string{cfg.DiagTLSCertFile, cfg.DiagTLSKeyFile} {
		if strings.TrimSpace(f) != "" {
			paths = append(paths, filepath.Clean(f))
		}
	}
	return paths
}

func isAncestorOrSamePath(parent, child string) bool {
	p := filepath.Clean(parent)
	c := filepath.Clean(child)
	if p == c {
		return true
	}
	if p == "/" {
		return strings.HasPrefix(c, "/")
	}
	return strings.HasPrefix(c, p+"/")
}

func pathsOverlap(a, b string) bool {
	return isAncestorOrSamePath(a, b) || isAncestorOrSamePath(b, a)
}

// checkOverlappingMounts rejects duplicate mount targets and any ancestor/child
// mount overlap touching protected EventWorks config, schema, CA, or TLS paths (F06-D).
func checkOverlappingMounts(targets []string, protected []string) error {
	clean := make([]string, 0, len(targets))
	seen := make(map[string]bool, len(targets))
	for _, raw := range targets {
		t := filepath.Clean(strings.TrimSpace(raw))
		if t == "" || t == "." {
			continue
		}
		if seen[t] {
			return fmt.Errorf("ambiguous duplicate mount target %q", t)
		}
		seen[t] = true
		clean = append(clean, t)
	}
	for i := 0; i < len(clean); i++ {
		for j := i + 1; j < len(clean); j++ {
			a, b := clean[i], clean[j]
			if !pathsOverlap(a, b) {
				continue
			}
			for _, p := range protected {
				if pathsOverlap(a, p) || pathsOverlap(b, p) {
					return fmt.Errorf("ambiguous overlapping mounts %q and %q can shadow protected path %q", a, b, p)
				}
			}
		}
	}
	return nil
}

func buildComposeEnv(opts Options, lookup func(string) string, appImg string) []string {
	envMap := make(map[string]string)
	if opts.Env != nil {
		for k, v := range opts.Env {
			envMap[k] = v
		}
	} else {
		for _, kv := range os.Environ() {
			if k, v, ok := strings.Cut(kv, "="); ok {
				envMap[k] = v
			}
		}
	}
	envMap["EVENTWORKS_IMAGE"] = appImg

	// F06-B: Synthetic defaults are permitted EXCLUSIVELY in explicit --offline-conformance mode.
	if opts.OfflineConformance {
		defaults := map[string]string{
			"EVENTWORKS_CONFIG_HOST_PATH":    "/tmp/offline-conformance-config.json",
			"EVENTWORKS_CA_BUNDLE_HOST_PATH": "/tmp/offline-conformance-ca.crt",
			"EVENTWORKS_DATABASE_DSN":        "postgres://ew_runtime:offline@db.internal:5432/eventworks?sslmode=verify-full",
			"EVENTWORKS_MIGRATOR_DSN":        "postgres://ew_migrator:offline@db.internal:5432/eventworks?sslmode=verify-full",
			"EVENTWORKS_KAFKA_SASL_USERNAME": "offline-user",
			"EVENTWORKS_KAFKA_SASL_PASSWORD": "offline-pass",
			"EVENTWORKS_CURSOR_HMAC_SECRET":  "0123456789abcdef0123456789abcdef",
		}
		for k, v := range defaults {
			if strings.TrimSpace(envMap[k]) == "" {
				envMap[k] = v
			}
		}
	}
	_ = lookup

	out := make([]string, 0, len(envMap))
	for k, v := range envMap {
		out = append(out, k+"="+v)
	}
	return out
}

func hasRawComposeBuild(raw string) bool {
	for _, line := range strings.Split(raw, "\n") {
		cleaned := stripInlineYAMLComment(line)
		if strings.TrimSpace(cleaned) == "" {
			continue
		}
		if strings.HasPrefix(cleaned, "  ") && strings.HasPrefix(strings.TrimSpace(cleaned), "build:") {
			return true
		}
	}
	return false
}

func parseComposeGraceSeconds(raw any) (int, error) {
	switch v := raw.(type) {
	case float64:
		return int(time.Duration(int64(v)) / time.Second), nil
	case string:
		d, err := time.ParseDuration(strings.TrimSpace(v))
		if err != nil {
			return 0, err
		}
		return int(d / time.Second), nil
	default:
		return 0, errors.New("missing stop_grace_period")
	}
}

// validateK8sAppManifests enforces the fixed EventWorks application topology,
// resolves and validates the Deployment's ACTUAL referenced ConfigMap configuration
// (verifying consistency with --config when supplied), and validates every
// resource against Kubernetes's own effective configuration (F06-B & F06-C).
func validateK8sAppManifests(docs []map[string]any, appImg string, explicitCfg *effectiveConfigSummary) (string, error) {
	configMaps := make(map[string]map[string]any)
	var deployDoc map[string]any
	var deployName string
	var sawDiagService bool
	var diagServicePort int64
	var ingresses []map[string]any

	// Pass 1: Enforce explicit resource allowlist, placeholders, single Deployment, and collect ConfigMaps/Services/Ingresses.
	for idx, doc := range docs {
		if err := checkNoPlaceholdersOrRFC5737(doc, fmt.Sprintf("app doc[%d]", idx)); err != nil {
			return "", err
		}
		apiVer := strField(doc, "apiVersion")
		kind := strField(doc, "kind")
		name := strField(mapField(doc, "metadata"), "name")
		gvk := apiVer + "/" + kind

		if !allowedK8sAppResources[gvk] {
			return "", fmt.Errorf("application manifests contain unapproved resource type %s (%s)", gvk, name)
		}

		switch kind {
		case "ConfigMap":
			if name == "" {
				return "", fmt.Errorf("app doc[%d]: ConfigMap missing metadata.name", idx)
			}
			if _, dup := configMaps[name]; dup {
				return "", fmt.Errorf("duplicate ConfigMap %q in application manifests", name)
			}
			configMaps[name] = doc

		case "Deployment":
			if deployDoc != nil {
				return "", fmt.Errorf("application manifests must declare exactly 1 Deployment (found unexpected Deployment/%s)", name)
			}
			deployDoc = doc
			deployName = name

		case "Service":
			spec := mapField(doc, "spec")
			svcType := strField(spec, "type")
			if svcType == "NodePort" || svcType == "LoadBalancer" {
				return "", fmt.Errorf("Service/%s uses forbidden public type %q", name, svcType)
			}
			if name == "eventworks-diagnostics" {
				sawDiagService = true
				for _, p := range sliceField(spec, "ports") {
					pm, _ := p.(map[string]any)
					if pn, ok := intField(pm, "port"); ok {
						diagServicePort = pn
					}
				}
			}

		case "ServiceAccount":
			if v, ok := boolField(doc, "automountServiceAccountToken"); !ok || v {
				return "", fmt.Errorf("ServiceAccount/%s must set automountServiceAccountToken=false", name)
			}

		case "Ingress":
			ingresses = append(ingresses, doc)
		}
	}

	if deployDoc == nil {
		return "", errors.New("application manifests must declare exactly 1 Deployment (found 0)")
	}

	// Pass 2: Resolve the Deployment's ACTUAL effective configuration from its env -> volumeMount -> volume -> ConfigMap (F06-C).
	k8sCfg, hasK8sCfg, err := resolveK8sDeploymentEffectiveConfig(deployDoc, configMaps)
	if err != nil {
		return "", fmt.Errorf("Deployment/%s effective config binding: %w", deployName, err)
	}
	if explicitCfg != nil {
		if !hasK8sCfg {
			return "", fmt.Errorf("Deployment/%s has no mounted ConfigMap configuration to match supplied --config (%s)", deployName, explicitCfg.CanonicalDigest)
		}
		if k8sCfg.CanonicalDigest != explicitCfg.CanonicalDigest {
			return "", fmt.Errorf("conflicting configuration: --config digest (%s) != actual Kubernetes ConfigMap digest (%s)",
				explicitCfg.CanonicalDigest, k8sCfg.CanonicalDigest)
		}
	}
	if !hasK8sCfg {
		k8sCfg = effectiveConfigSummary{ShutdownTimeoutSec: 25}
	}

	// Pass 3: Validate Deployment, diagnostics Service, and ALL Ingress documents against Kubernetes's OWN effective config.
	minGraceSec := k8sCfg.ShutdownTimeoutSec + 10
	if err := validateK8sDeployment(deployDoc, appImg, k8sCfg, minGraceSec); err != nil {
		return "", fmt.Errorf("Deployment/%s: %w", deployName, err)
	}

	for _, ing := range ingresses {
		iname := strField(mapField(ing, "metadata"), "name")
		if err := validateK8sIngressNoDiagnostics(ing, k8sCfg.DiagPort); err != nil {
			return "", fmt.Errorf("Ingress/%s: %w", iname, err)
		}
	}

	if k8sCfg.DiagAddr != "" && !k8sCfg.DiagLoopback {
		if !sawDiagService || (k8sCfg.DiagPort > 0 && diagServicePort != int64(k8sCfg.DiagPort)) {
			return "", fmt.Errorf("non-loopback diagnostics (%s) requires ClusterIP Service/eventworks-diagnostics matching port %d", k8sCfg.DiagAddr, k8sCfg.DiagPort)
		}
	}
	return k8sCfg.CanonicalDigest, nil
}

// resolveK8sDeploymentEffectiveConfig binds validation to the ACTUAL configuration
// file referenced by the Deployment container's EVENTWORKS_CONFIG_FILE, its
// read-only volumeMount, the backing ConfigMap volume, and the ConfigMap data key (F06-C).
func resolveK8sDeploymentEffectiveConfig(deployDoc map[string]any, configMaps map[string]map[string]any) (effectiveConfigSummary, bool, error) {
	podSpec := mapField(mapField(mapField(deployDoc, "spec"), "template"), "spec")
	containers := sliceField(podSpec, "containers")
	if len(containers) == 0 {
		return effectiveConfigSummary{}, false, errors.New("Deployment declares zero containers")
	}

	// Locate primary runtime container ("eventworks", or first container if renamed).
	var runtimeC map[string]any
	for _, rawC := range containers {
		cm, _ := rawC.(map[string]any)
		if strField(cm, "name") == "eventworks" {
			runtimeC = cm
			break
		}
	}
	if runtimeC == nil {
		runtimeC, _ = containers[0].(map[string]any)
	}

	businessEnabled := false
	configFilePath := ""
	for _, ev := range sliceField(runtimeC, "env") {
		em, _ := ev.(map[string]any)
		switch strField(em, "name") {
		case "EVENTWORKS_BUSINESS_ENABLED":
			if strings.EqualFold(strings.TrimSpace(strField(em, "value")), "true") {
				businessEnabled = true
			}
		case "EVENTWORKS_CONFIG_FILE":
			configFilePath = strings.TrimSpace(strField(em, "value"))
		}
	}

	if !businessEnabled && configFilePath == "" {
		return effectiveConfigSummary{}, false, nil
	}
	if businessEnabled && configFilePath == "" {
		return effectiveConfigSummary{}, false, errors.New("EVENTWORKS_BUSINESS_ENABLED=true requires EVENTWORKS_CONFIG_FILE")
	}

	cleanCfgPath := filepath.Clean(configFilePath)
	var volName, relKey string
	foundMount := false
	for _, rawVM := range sliceField(runtimeC, "volumeMounts") {
		vm, _ := rawVM.(map[string]any)
		mp := filepath.Clean(strField(vm, "mountPath"))
		subPath := strings.TrimSpace(strField(vm, "subPath"))
		if mp == cleanCfgPath {
			ro, ok := boolField(vm, "readOnly")
			if !ok || !ro {
				return effectiveConfigSummary{}, false, fmt.Errorf("config volumeMount %q must set readOnly=true", mp)
			}
			volName = strField(vm, "name")
			if subPath != "" {
				relKey = subPath
			} else {
				relKey = filepath.Base(cleanCfgPath)
			}
			foundMount = true
			break
		}
		if strings.HasPrefix(cleanCfgPath, mp+"/") {
			ro, ok := boolField(vm, "readOnly")
			if !ok || !ro {
				return effectiveConfigSummary{}, false, fmt.Errorf("config volumeMount %q must set readOnly=true", mp)
			}
			volName = strField(vm, "name")
			rel := strings.TrimPrefix(cleanCfgPath, mp+"/")
			if subPath != "" {
				relKey = filepath.Join(subPath, rel)
			} else {
				relKey = rel
			}
			foundMount = true
			break
		}
	}
	if !foundMount || volName == "" {
		return effectiveConfigSummary{}, false, fmt.Errorf("no read-only volumeMount covers EVENTWORKS_CONFIG_FILE (%s)", configFilePath)
	}

	// Resolve backing ConfigMap volume.
	var cmName string
	dataKey := relKey
	foundVol := false
	for _, rawV := range sliceField(podSpec, "volumes") {
		vm, _ := rawV.(map[string]any)
		if strField(vm, "name") != volName {
			continue
		}
		foundVol = true
		cmSpec := mapField(vm, "configMap")
		if cmSpec == nil || strField(cmSpec, "name") == "" {
			return effectiveConfigSummary{}, false, fmt.Errorf("config volume %q must be backed by a ConfigMap", volName)
		}
		if opt, ok := boolField(cmSpec, "optional"); ok && opt {
			return effectiveConfigSummary{}, false, fmt.Errorf("config ConfigMap volume %q must not be optional=true", volName)
		}
		cmName = strField(cmSpec, "name")
		// Respect explicit configMap.items path->key remapping when present.
		items := sliceField(cmSpec, "items")
		if len(items) > 0 {
			mapped := false
			for _, rawItem := range items {
				im, _ := rawItem.(map[string]any)
				if filepath.Clean(strField(im, "path")) == filepath.Clean(relKey) {
					dataKey = strField(im, "key")
					mapped = true
					break
				}
			}
			if !mapped {
				return effectiveConfigSummary{}, false, fmt.Errorf("configMap.items on volume %q does not project %q", volName, relKey)
			}
		}
		break
	}
	if !foundVol {
		return effectiveConfigSummary{}, false, fmt.Errorf("config volume %q referenced by volumeMount is not declared in podSpec.volumes", volName)
	}

	cmDoc, ok := configMaps[cmName]
	if !ok {
		return effectiveConfigSummary{}, false, fmt.Errorf("referenced ConfigMap %q not found in rendered application manifests", cmName)
	}
	rawJSON := strField(mapField(cmDoc, "data"), dataKey)
	if strings.TrimSpace(rawJSON) == "" {
		return effectiveConfigSummary{}, false, fmt.Errorf("ConfigMap/%s missing non-empty data[%q]", cmName, dataKey)
	}
	parsed, err := inspectBusinessConfigJSON([]byte(rawJSON))
	if err != nil {
		return effectiveConfigSummary{}, false, fmt.Errorf("ConfigMap/%s[%s]: %w", cmName, dataKey, err)
	}
	return parsed, true, nil
}

func validateK8sDeployment(doc map[string]any, appImg string, cfgSummary effectiveConfigSummary, minGraceSec int) error {
	spec := mapField(doc, "spec")
	if rep, ok := intField(spec, "replicas"); !ok || rep != 1 {
		return fmt.Errorf("replicas must be 1 (got %v)", spec["replicas"])
	}
	if strField(mapField(spec, "strategy"), "type") != "Recreate" {
		return errors.New("strategy.type must be Recreate for single-replica no-overlap rollout")
	}

	podSpec := mapField(mapField(spec, "template"), "spec")
	if err := validateK8sPodSecurityAndGrace(podSpec, minGraceSec); err != nil {
		return err
	}

	// Reject any hostPath volume and enforce runtime secret-volume isolation (F06-C).
	for _, v := range sliceField(podSpec, "volumes") {
		vm, _ := v.(map[string]any)
		if vm == nil {
			continue
		}
		if vm["hostPath"] != nil {
			return errors.New("hostPath volumes are forbidden")
		}
		if sec := mapField(vm, "secret"); sec != nil {
			sname := strField(sec, "secretName")
			if sname == "eventworks-migrator-secrets" || strings.Contains(strings.ToLower(sname), "migrator") {
				return fmt.Errorf("runtime podSpec must not mount migrator Secret %q", sname)
			}
		}
	}

	containers := sliceField(podSpec, "containers")
	initContainers := sliceField(podSpec, "initContainers")
	// F06-D: Enforce approved single-container topology and reject unapproved initContainers.
	if len(initContainers) > 0 {
		return fmt.Errorf("Deployment must not declare unapproved initContainers (found %d)", len(initContainers))
	}
	if len(containers) != 1 {
		return fmt.Errorf("Deployment must declare exactly 1 runtime container (found %d)", len(containers))
	}

	c, _ := containers[0].(map[string]any)
	cname := strField(c, "name")
	if cname != "eventworks" {
		return fmt.Errorf("Deployment runtime container must be named 'eventworks' (got %q)", cname)
	}
	if err := validateK8sContainerBaseline(c, appImg, false); err != nil {
		return fmt.Errorf("container/%s: %w", cname, err)
	}
	if err := validateRuntimeCommandTokens(k8sContainerCommandAndArgs(c)); err != nil {
		return fmt.Errorf("container/%s command/args: %w", cname, err)
	}
	cfgFilePath := ""
	for _, ev := range sliceField(c, "env") {
		em, _ := ev.(map[string]any)
		if strField(em, "name") == "EVENTWORKS_CONFIG_FILE" {
			cfgFilePath = strings.TrimSpace(strField(em, "value"))
		}
	}
	if err := checkOverlappingMounts(k8sMountPaths(c), protectedMountPaths(cfgFilePath, cfgSummary)); err != nil {
		return fmt.Errorf("container/%s mounts: %w", cname, err)
	}
	if err := requireReadOnlyMount(c, "/etc/eventworks/config"); err != nil {
		return fmt.Errorf("container/%s: %w", cname, err)
	}
	if err := requireReadOnlyMount(c, "/etc/eventworks/schemas"); err != nil {
		return fmt.Errorf("container/%s: %w", cname, err)
	}
	if cfgSummary.NeedsCertMount {
		for _, certFile := range cfgSummary.CertFiles {
			if err := requireReadOnlyMount(c, certFile); err != nil {
				return fmt.Errorf("container/%s: config requires TLS/CA mount covering %s: %w", cname, certFile, err)
			}
		}
	}
	// Verify diagnostics bearer_token_env wired strictly via non-optional secretKeyRef (never plaintext!).
	if cfgSummary.DiagBearerTokenEnv != "" {
		if err := requireNonOptionalSecretEnv(c, cfgSummary.DiagBearerTokenEnv); err != nil {
			return fmt.Errorf("container/%s diagnostics bearer secret: %w", cname, err)
		}
	}
	// Verify diagnostics TLS material (cert/key) is mounted read-only from a non-optional Secret volume (F06-B).
	for _, tlsPath := range []string{cfgSummary.DiagTLSCertFile, cfgSummary.DiagTLSKeyFile} {
		if strings.TrimSpace(tlsPath) == "" {
			continue
		}
		if err := requireReadOnlySecretVolumeMount(c, podSpec, filepath.Dir(tlsPath)); err != nil {
			return fmt.Errorf("container/%s diagnostics TLS secret mount (%s): %w", cname, tlsPath, err)
		}
	}
	return nil
}

func validateK8sMigrateManifests(docs []map[string]any, appImg string) error {
	var jobCount int
	for idx, doc := range docs {
		if err := checkNoPlaceholdersOrRFC5737(doc, fmt.Sprintf("migrate doc[%d]", idx)); err != nil {
			return err
		}
		apiVer := strField(doc, "apiVersion")
		kind := strField(doc, "kind")
		name := strField(mapField(doc, "metadata"), "name")
		gvk := apiVer + "/" + kind

		if !allowedK8sMigrateResources[gvk] {
			return fmt.Errorf("migration manifests contain unapproved resource type %s (%s)", gvk, name)
		}

		switch kind {
		case "ServiceAccount":
			if v, ok := boolField(doc, "automountServiceAccountToken"); !ok || v {
				return fmt.Errorf("ServiceAccount/%s must set automountServiceAccountToken=false", name)
			}

		case "NetworkPolicy":
			spec := mapField(doc, "spec")
			if ing := sliceField(spec, "ingress"); len(ing) > 0 {
				return fmt.Errorf("migrate NetworkPolicy/%s must have empty ingress", name)
			}
			for _, eg := range sliceField(spec, "egress") {
				egm, _ := eg.(map[string]any)
				for _, p := range sliceField(egm, "ports") {
					pm, _ := p.(map[string]any)
					pnum, ok := intField(pm, "port")
					if !ok || (pnum != 53 && pnum != 5432) {
						return fmt.Errorf("migrate NetworkPolicy/%s allows forbidden egress port %v (only 53/5432 permitted)", name, pm["port"])
					}
				}
			}

		case "Job":
			jobCount++
			if jobCount > 1 {
				return fmt.Errorf("migration manifests must declare exactly 1 Job (found unexpected Job/%s)", name)
			}
			spec := mapField(doc, "spec")
			if bl, ok := intField(spec, "backoffLimit"); !ok || bl != 0 {
				return fmt.Errorf("Job/%s must set backoffLimit=0", name)
			}
			podSpec := mapField(mapField(spec, "template"), "spec")
			if rp := strField(podSpec, "restartPolicy"); rp != "Never" {
				return fmt.Errorf("Job/%s podSpec.restartPolicy must be Never (got %q)", name, rp)
			}
			if err := validateK8sPodSecurityAndGrace(podSpec, 35); err != nil {
				return fmt.Errorf("Job/%s: %w", name, err)
			}
			for _, v := range sliceField(podSpec, "volumes") {
				vm, _ := v.(map[string]any)
				if vm == nil {
					continue
				}
				if vm["hostPath"] != nil {
					return fmt.Errorf("Job/%s must not use hostPath volumes", name)
				}
				if sec := mapField(vm, "secret"); sec != nil {
					sname := strField(sec, "secretName")
					low := strings.ToLower(sname)
					if sname == "eventworks-runtime-secrets" || strings.Contains(low, "runtime") || strings.Contains(low, "diagnostics") || strings.Contains(low, "kafka") {
						return fmt.Errorf("Job/%s must not mount runtime/diagnostics/kafka Secret %q", name, sname)
					}
				}
			}
			containers := sliceField(podSpec, "containers")
			initContainers := sliceField(podSpec, "initContainers")
			if len(initContainers) > 0 {
				return fmt.Errorf("Job/%s must not declare unapproved initContainers (found %d)", name, len(initContainers))
			}
			if len(containers) != 1 {
				return fmt.Errorf("Job/%s must declare exactly 1 container (found %d)", name, len(containers))
			}
			c, _ := containers[0].(map[string]any)
			if err := validateK8sContainerBaseline(c, appImg, true); err != nil {
				return fmt.Errorf("Job/%s container/%s: %w", name, strField(c, "name"), err)
			}
			if err := validateMigrateCommandTokens(k8sContainerCommandAndArgs(c)); err != nil {
				return fmt.Errorf("Job/%s container/%s command/args: %w", name, strField(c, "name"), err)
			}
			if err := checkOverlappingMounts(k8sMountPaths(c), protectedMountPaths("", effectiveConfigSummary{})); err != nil {
				return fmt.Errorf("Job/%s container/%s mounts: %w", name, strField(c, "name"), err)
			}
			if err := requireNonOptionalSecretEnvWithName(c, "EVENTWORKS_MIGRATOR_DSN", "eventworks-migrator-secrets"); err != nil {
				return fmt.Errorf("Job/%s: %w", name, err)
			}
		}
	}
	if jobCount != 1 {
		return fmt.Errorf("migration manifests must declare exactly 1 Job (found %d)", jobCount)
	}
	return nil
}

func k8sContainerCommandAndArgs(c map[string]any) []string {
	var tokens []string
	for _, raw := range sliceField(c, "command") {
		if s, ok := raw.(string); ok {
			tokens = append(tokens, s)
		}
	}
	for _, raw := range sliceField(c, "args") {
		if s, ok := raw.(string); ok {
			tokens = append(tokens, s)
		}
	}
	return tokens
}

func k8sMountPaths(c map[string]any) []string {
	var out []string
	for _, vm := range sliceField(c, "volumeMounts") {
		m, _ := vm.(map[string]any)
		if mp := strField(m, "mountPath"); mp != "" {
			out = append(out, mp)
		}
	}
	return out
}

func validateK8sPodSecurityAndGrace(podSpec map[string]any, minGraceSec int) error {
	if v, ok := boolField(podSpec, "automountServiceAccountToken"); !ok || v {
		return errors.New("podSpec must set automountServiceAccountToken=false")
	}
	if v, ok := boolField(podSpec, "hostNetwork"); ok && v {
		return errors.New("podSpec must not set hostNetwork=true")
	}
	grace, ok := intField(podSpec, "terminationGracePeriodSeconds")
	if !ok || grace < int64(minGraceSec) {
		return fmt.Errorf("terminationGracePeriodSeconds (%v) < required %ds", podSpec["terminationGracePeriodSeconds"], minGraceSec)
	}
	sc := mapField(podSpec, "securityContext")
	if v, ok := boolField(sc, "runAsNonRoot"); !ok || !v {
		return errors.New("pod securityContext must set runAsNonRoot=true")
	}
	if u, ok := intField(sc, "runAsUser"); !ok || u != 65532 {
		return errors.New("pod securityContext must set runAsUser=65532")
	}
	if g, ok := intField(sc, "runAsGroup"); !ok || g != 65532 {
		return errors.New("pod securityContext must set runAsGroup=65532")
	}
	if strField(mapField(sc, "seccompProfile"), "type") != "RuntimeDefault" {
		return errors.New("pod securityContext must set seccompProfile.type=RuntimeDefault")
	}
	return nil
}

func validateK8sContainerBaseline(c map[string]any, appImg string, isMigrate bool) error {
	if c == nil {
		return errors.New("nil container spec")
	}
	if strField(c, "image") != appImg {
		return fmt.Errorf("container image (%q) does not match authoritative APP_IMAGE (%q)", strField(c, "image"), appImg)
	}
	sc := mapField(c, "securityContext")
	if v, ok := boolField(sc, "privileged"); ok && v {
		return errors.New("container must not run privileged")
	}
	if v, ok := boolField(sc, "allowPrivilegeEscalation"); !ok || v {
		return errors.New("container securityContext must set allowPrivilegeEscalation=false")
	}
	if v, ok := boolField(sc, "readOnlyRootFilesystem"); !ok || !v {
		return errors.New("container securityContext must set readOnlyRootFilesystem=true")
	}
	if v, ok := boolField(sc, "runAsNonRoot"); !ok || !v {
		return errors.New("container securityContext must set runAsNonRoot=true")
	}
	if u, ok := intField(sc, "runAsUser"); !ok || u != 65532 {
		return errors.New("container securityContext must set runAsUser=65532")
	}
	if g, ok := intField(sc, "runAsGroup"); !ok || g != 65532 {
		return errors.New("container securityContext must set runAsGroup=65532")
	}
	drops := sliceField(mapField(sc, "capabilities"), "drop")
	droppedAll := false
	for _, d := range drops {
		if s, ok := d.(string); ok && s == "ALL" {
			droppedAll = true
		}
	}
	if !droppedAll {
		return errors.New("container securityContext must drop ALL capabilities")
	}

	// Enforce credential isolation across BOTH env[*].valueFrom.secretKeyRef AND envFrom[*].secretRef (F06-C).
	if isMigrate {
		for _, ev := range sliceField(c, "env") {
			em, _ := ev.(map[string]any)
			ename := strField(em, "name")
			if ename == "EVENTWORKS_DATABASE_DSN" || strings.HasPrefix(ename, "EVENTWORKS_KAFKA_") ||
				ename == "EVENTWORKS_CURSOR_HMAC_SECRET" || strings.HasPrefix(ename, "EVENTWORKS_DIAGNOSTICS_") {
				return fmt.Errorf("migration container must not inherit runtime/ops env %q", ename)
			}
			skRef := mapField(mapField(em, "valueFrom"), "secretKeyRef")
			sname := strField(skRef, "name")
			low := strings.ToLower(sname)
			if sname == "eventworks-runtime-secrets" || strings.Contains(low, "runtime") || strings.Contains(low, "diagnostics") || strings.Contains(low, "kafka") {
				return fmt.Errorf("migration container must not reference secret %q", sname)
			}
		}
		for _, ef := range sliceField(c, "envFrom") {
			efm, _ := ef.(map[string]any)
			sname := strField(mapField(efm, "secretRef"), "name")
			low := strings.ToLower(sname)
			if sname != "" && (sname == "eventworks-runtime-secrets" || strings.Contains(low, "runtime") || strings.Contains(low, "diagnostics") || strings.Contains(low, "kafka")) {
				return fmt.Errorf("migration container envFrom must not reference secret %q", sname)
			}
		}
	} else {
		for _, ev := range sliceField(c, "env") {
			em, _ := ev.(map[string]any)
			ename := strField(em, "name")
			if ename == "EVENTWORKS_MIGRATOR_DSN" {
				return errors.New("runtime container must not reference EVENTWORKS_MIGRATOR_DSN")
			}
			skRef := mapField(mapField(em, "valueFrom"), "secretKeyRef")
			sname := strField(skRef, "name")
			if sname == "eventworks-migrator-secrets" || strings.Contains(strings.ToLower(sname), "migrator") {
				return fmt.Errorf("runtime container must not reference migrator secret %q", sname)
			}
		}
		for _, ef := range sliceField(c, "envFrom") {
			efm, _ := ef.(map[string]any)
			sname := strField(mapField(efm, "secretRef"), "name")
			if sname != "" && (sname == "eventworks-migrator-secrets" || strings.Contains(strings.ToLower(sname), "migrator")) {
				return fmt.Errorf("runtime container envFrom must not reference migrator secret %q", sname)
			}
		}
	}
	return nil
}

func requireReadOnlyMount(c map[string]any, targetDir string) error {
	for _, vm := range sliceField(c, "volumeMounts") {
		m, _ := vm.(map[string]any)
		mp := strField(m, "mountPath")
		if mp == targetDir || strings.HasPrefix(targetDir, mp+"/") {
			ro, ok := boolField(m, "readOnly")
			if !ok || !ro {
				return fmt.Errorf("volumeMount %q must set readOnly=true", mp)
			}
			return nil
		}
	}
	return fmt.Errorf("missing required read-only volumeMount covering %q", targetDir)
}

func requireReadOnlySecretVolumeMount(c map[string]any, podSpec map[string]any, targetDir string) error {
	volName := ""
	for _, vm := range sliceField(c, "volumeMounts") {
		m, _ := vm.(map[string]any)
		mp := strField(m, "mountPath")
		if mp == targetDir || strings.HasPrefix(targetDir, mp+"/") {
			ro, ok := boolField(m, "readOnly")
			if !ok || !ro {
				return fmt.Errorf("volumeMount %q must set readOnly=true", mp)
			}
			volName = strField(m, "name")
			break
		}
	}
	if volName == "" {
		return fmt.Errorf("missing required read-only volumeMount covering %q", targetDir)
	}
	for _, v := range sliceField(podSpec, "volumes") {
		vm, _ := v.(map[string]any)
		if strField(vm, "name") != volName {
			continue
		}
		sec := mapField(vm, "secret")
		if sec == nil || strField(sec, "secretName") == "" {
			return fmt.Errorf("volume %q backing %q must reference a Kubernetes Secret (secret.secretName)", volName, targetDir)
		}
		if opt, ok := boolField(sec, "optional"); ok && opt {
			return fmt.Errorf("volume %q backing %q must not be marked optional=true", volName, targetDir)
		}
		return nil
	}
	return fmt.Errorf("volume %q referenced by %q is not declared in podSpec.volumes", volName, targetDir)
}

func requireNonOptionalSecretEnv(c map[string]any, envName string) error {
	for _, ev := range sliceField(c, "env") {
		em, _ := ev.(map[string]any)
		if strField(em, "name") != envName {
			continue
		}
		if strField(em, "value") != "" {
			return fmt.Errorf("env %s must use valueFrom.secretKeyRef, never plaintext value", envName)
		}
		skRef := mapField(mapField(em, "valueFrom"), "secretKeyRef")
		if strField(skRef, "name") == "" || strField(skRef, "key") == "" {
			return fmt.Errorf("env %s missing valid secretKeyRef name/key", envName)
		}
		if opt, ok := boolField(skRef, "optional"); ok && opt {
			return fmt.Errorf("env %s secretKeyRef must not be optional=true", envName)
		}
		return nil
	}
	return fmt.Errorf("missing required Secret env %s in container", envName)
}

func requireNonOptionalSecretEnvWithName(c map[string]any, envName, wantSecretName string) error {
	for _, ev := range sliceField(c, "env") {
		em, _ := ev.(map[string]any)
		if strField(em, "name") != envName {
			continue
		}
		skRef := mapField(mapField(em, "valueFrom"), "secretKeyRef")
		if strField(skRef, "name") != wantSecretName || strField(skRef, "key") == "" {
			return fmt.Errorf("env %s must reference Secret %q", envName, wantSecretName)
		}
		if opt, ok := boolField(skRef, "optional"); ok && opt {
			return fmt.Errorf("env %s secretKeyRef must not be optional=true", envName)
		}
		return nil
	}
	return fmt.Errorf("missing required Secret env %s referencing %q", envName, wantSecretName)
}

// validateK8sIngressNoDiagnostics inspects BOTH spec.defaultBackend AND every
// rule path backend across every Ingress document (F06-B & F06-C).
func validateK8sIngressNoDiagnostics(doc map[string]any, diagPort int) error {
	checkBackend := func(backend map[string]any, loc string) error {
		if backend == nil {
			return nil
		}
		svc := mapField(backend, "service")
		svcName := strField(svc, "name")
		if svcName == "" {
			svcName = strField(backend, "serviceName")
		}
		portMap := mapField(svc, "port")
		portName := strField(portMap, "name")
		portNum, _ := intField(portMap, "number")
		if portNum == 0 {
			portNum, _ = intField(backend, "servicePort")
		}
		if portName == "" {
			portName = strField(backend, "servicePort")
		}
		if strings.Contains(strings.ToLower(svcName), "diagnostics") ||
			strings.EqualFold(portName, "diagnostics") ||
			portNum == 9090 ||
			(diagPort > 0 && portNum == int64(diagPort)) {
			return fmt.Errorf("%s exposes protected diagnostics backend (service=%q port=%v/%q)", loc, svcName, portNum, portName)
		}
		return nil
	}

	spec := mapField(doc, "spec")
	if err := checkBackend(mapField(spec, "defaultBackend"), "spec.defaultBackend"); err != nil {
		return err
	}
	if err := checkBackend(mapField(spec, "backend"), "spec.backend"); err != nil {
		return err
	}
	for rIdx, r := range sliceField(spec, "rules") {
		rm, _ := r.(map[string]any)
		for pIdx, p := range sliceField(mapField(rm, "http"), "paths") {
			pm, _ := p.(map[string]any)
			if err := checkBackend(mapField(pm, "backend"), fmt.Sprintf("spec.rules[%d].http.paths[%d].backend", rIdx, pIdx)); err != nil {
				return err
			}
		}
	}
	return nil
}

func checkNoPlaceholdersOrRFC5737(v any, loc string) error {
	switch x := v.(type) {
	case string:
		if placeholderRE.MatchString(x) {
			return fmt.Errorf("%s contains unresolved placeholder value", loc)
		}
		if rfc5737RE.MatchString(x) {
			return fmt.Errorf("%s contains RFC 5737 template CIDR (%s)", loc, x)
		}
	case map[string]any:
		for k, val := range x {
			if err := checkNoPlaceholdersOrRFC5737(val, loc+"."+k); err != nil {
				return err
			}
		}
	case []any:
		for i, val := range x {
			if err := checkNoPlaceholdersOrRFC5737(val, fmt.Sprintf("%s[%d]", loc, i)); err != nil {
				return err
			}
		}
	}
	return nil
}

func mapField(m map[string]any, k string) map[string]any {
	if m == nil {
		return nil
	}
	sub, _ := m[k].(map[string]any)
	return sub
}

func sliceField(m map[string]any, k string) []any {
	if m == nil {
		return nil
	}
	sub, _ := m[k].([]any)
	return sub
}

func strField(m map[string]any, k string) string {
	if m == nil {
		return ""
	}
	s, _ := m[k].(string)
	return s
}

func boolField(m map[string]any, k string) (bool, bool) {
	if m == nil {
		return false, false
	}
	b, ok := m[k].(bool)
	return b, ok
}

func intField(m map[string]any, k string) (int64, bool) {
	if m == nil {
		return 0, false
	}
	switch v := m[k].(type) {
	case int64:
		return v, true
	case int:
		return int64(v), true
	case float64:
		return int64(v), true
	default:
		return 0, false
	}
}

func main() {
	var opts Options
	var composeFiles, composeMigrateFiles stringList
	flag.BoolVar(&opts.OfflineConformance, "offline-conformance", false, "Explicitly permit synthetic Compose env interpolation for offline conformance tests only")
	flag.StringVar(&opts.ConfigFile, "config", "", "Path to approved effective business config JSON (verified for digest equality against actual mounted/ConfigMap config)")
	flag.Var(&composeFiles, "compose-file", "Repeatable release runtime Compose file")
	flag.Var(&composeMigrateFiles, "compose-migrate", "Repeatable release migration Compose file")
	flag.StringVar(&opts.RenderedManifests, "rendered-manifests", "", "Path to rendered Kubernetes application YAML")
	flag.StringVar(&opts.MigrateManifests, "migrate-manifests", "", "Path to rendered Kubernetes migration Job YAML")
	flag.Parse()

	opts.ComposeFiles = composeFiles
	opts.ComposeMigrateFiles = composeMigrateFiles

	msg, err := Validate(opts)
	if err != nil {
		fmt.Fprintf(os.Stderr, "PREFLIGHT FAIL: %v\n", err)
		os.Exit(1)
	}
	fmt.Println(msg)
}
