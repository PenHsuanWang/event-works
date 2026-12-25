// Command deploycheck implements the structural EW-PR07 effective release
// preflight and offline conformance validator (Decisions X & Y; F03-A, F06-A, F06-B).
//
// Strict mode separation (F06-B):
//   - Default mode (effective release preflight): NEVER injects synthetic env
//     values; fails closed when mandatory deployment env vars or files are
//     missing; NEVER prints raw resolved Compose YAML/JSON or secrets on failure.
//   - --offline-conformance: permits synthetic non-secret interpolation values
//     exclusively for offline repository conformance tests (never live qualification).
package main

import (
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
	ShutdownTimeoutSec int
	NeedsCertMount     bool
	CertDirs           []string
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
	User            string             `json:"user"`
	ReadOnly        bool               `json:"read_only"`
	Privileged      bool               `json:"privileged"`
	NetworkMode     string             `json:"network_mode"`
	CapDrop         []string           `json:"cap_drop"`
	SecurityOpt     []string           `json:"security_opt"`
	StopGracePeriod any                `json:"stop_grace_period"`
	Environment     map[string]*string `json:"environment"`
	Volumes         []composeVolume    `json:"volumes"`
}

type composeVolume struct {
	Type     string `json:"type"`
	Source   string `json:"source"`
	Target   string `json:"target"`
	ReadOnly bool   `json:"read_only"`
}

// Validate executes full structural release preflight or explicit offline conformance.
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

	// 2. Parse effective business config when --config is supplied.
	cfgSummary := effectiveConfigSummary{ShutdownTimeoutSec: 25}
	hasExplicitConfig := false
	if opts.ConfigFile != "" {
		rawCfg, err := os.ReadFile(opts.ConfigFile)
		if err != nil {
			return "", fmt.Errorf("read config file: %w", err)
		}
		parsed, err := inspectBusinessConfigJSON(rawCfg)
		if err != nil {
			return "", fmt.Errorf("business config: %w", err)
		}
		cfgSummary = parsed
		hasExplicitConfig = true
	}

	// 3. Parse rendered Kubernetes manifests structurally first so embedded ConfigMap
	//    config.json can also supply effective shutdown/diagnostics/CA settings if --config omitted.
	var appDocs []map[string]any
	if opts.RenderedManifests != "" {
		raw, err := os.ReadFile(opts.RenderedManifests)
		if err != nil {
			return "", fmt.Errorf("read rendered manifests: %w", err)
		}
		docs, err := parseYAMLDocuments(string(raw))
		if err != nil {
			return "", fmt.Errorf("parse rendered manifests YAML: %w", err)
		}
		appDocs = docs
		if !hasExplicitConfig {
			if emb, found, err := extractEmbeddedConfigMapJSON(docs); err != nil {
				return "", fmt.Errorf("embedded ConfigMap config.json: %w", err)
			} else if found {
				cfgSummary = emb
			}
		}
	}

	minGraceSec := cfgSummary.ShutdownTimeoutSec + 10

	// 4. Validate effective Compose stacks structurally via `docker compose config --format json`.
	if len(opts.ComposeFiles) > 0 {
		if err := validateComposeStack(opts, lookup, "eventworks", opts.ComposeFiles, appImg, cfgSummary, minGraceSec); err != nil {
			return "", err
		}
	}
	if len(opts.ComposeMigrateFiles) > 0 {
		if err := validateComposeStack(opts, lookup, "eventworks-migrate", opts.ComposeMigrateFiles, appImg, cfgSummary, minGraceSec); err != nil {
			return "", err
		}
	}

	// 5. Validate rendered Kubernetes application manifests structurally (F06-B).
	if len(appDocs) > 0 {
		if err := validateK8sAppManifests(appDocs, appImg, cfgSummary, minGraceSec); err != nil {
			return "", err
		}
	}

	// 6. Validate rendered Kubernetes Migration Job manifests structurally (F06-B).
	if opts.MigrateManifests != "" {
		raw, err := os.ReadFile(opts.MigrateManifests)
		if err != nil {
			return "", fmt.Errorf("read migrate manifests: %w", err)
		}
		migDocs, err := parseYAMLDocuments(string(raw))
		if err != nil {
			return "", fmt.Errorf("parse migrate manifests YAML: %w", err)
		}
		if err := validateK8sMigrateManifests(migDocs, appImg); err != nil {
			return "", err
		}
	}

	modeLabel := "EFFECTIVE_RELEASE_PREFLIGHT"
	if opts.OfflineConformance {
		modeLabel = "OFFLINE_CONFORMANCE_ONLY"
	}
	return fmt.Sprintf("PREFLIGHT PASS [%s]: authoritative APP_IMAGE (%s) verified structurally (shutdown=%ds, min_grace=%ds)",
		modeLabel, appImg, cfgSummary.ShutdownTimeoutSec, minGraceSec), nil
}

func inspectBusinessConfigJSON(raw []byte) (effectiveConfigSummary, error) {
	if placeholderRE.Match(raw) {
		return effectiveConfigSummary{}, errors.New("contains unresolved placeholder endpoints or secrets")
	}
	var root map[string]any
	if err := json.Unmarshal(raw, &root); err != nil {
		return effectiveConfigSummary{}, fmt.Errorf("invalid JSON: %w", err)
	}
	res := effectiveConfigSummary{ShutdownTimeoutSec: 25}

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
				dir := filepath.Dir(s)
				if !slices.Contains(res.CertDirs, dir) {
					res.CertDirs = append(res.CertDirs, dir)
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

func extractEmbeddedConfigMapJSON(docs []map[string]any) (effectiveConfigSummary, bool, error) {
	for _, doc := range docs {
		if strField(doc, "kind") != "ConfigMap" {
			continue
		}
		meta := mapField(doc, "metadata")
		if strField(meta, "name") != "eventworks-config" {
			continue
		}
		data := mapField(doc, "data")
		cfgStr := strField(data, "config.json")
		if cfgStr == "" {
			return effectiveConfigSummary{}, false, errors.New("ConfigMap eventworks-config missing data.config.json")
		}
		parsed, err := inspectBusinessConfigJSON([]byte(cfgStr))
		return parsed, true, err
	}
	return effectiveConfigSummary{}, false, nil
}

func validateComposeStack(
	opts Options,
	lookup func(string) string,
	expectedService string,
	files []string,
	appImg string,
	cfgSummary effectiveConfigSummary,
	minGraceSec int,
) error {
	var args []string
	args = append(args, "compose")
	for _, cf := range files {
		raw, err := os.ReadFile(cf)
		if err != nil {
			return fmt.Errorf("read compose file %s: %w", cf, err)
		}
		// Reject raw build: directive in ANY release Compose file (including mixed build+image).
		if hasRawComposeBuild(string(raw)) {
			return fmt.Errorf("release compose file %s contains 'build:'; release must consume single APP_IMAGE without implicit rebuild", filepath.Base(cf))
		}
		args = append(args, "-f", cf)
	}
	args = append(args, "config", "--format", "json")

	if _, err := exec.LookPath("docker"); err != nil {
		return errors.New("docker compose CLI is required to resolve effective release Compose configuration")
	}

	cmdEnv := buildComposeEnv(opts, lookup, appImg)
	cmd := exec.Command("docker", args...)
	cmd.Env = cmdEnv
	out, err := cmd.Output()
	if err != nil {
		// F06-B: NEVER echo raw resolved Compose output or raw stderr containing secret env values!
		return fmt.Errorf("docker compose config failed for %s stack (missing required effective env vars or invalid compose syntax; run in effective mode with all required env variables set)", expectedService)
	}

	var doc composeDoc
	if err := json.Unmarshal(out, &doc); err != nil {
		return fmt.Errorf("parse resolved %s compose JSON: %w", expectedService, err)
	}

	if len(doc.Services) != 1 {
		return fmt.Errorf("resolved %s compose stack must declare exactly 1 service (found %d)", expectedService, len(doc.Services))
	}
	svc, ok := doc.Services[expectedService]
	if !ok {
		return fmt.Errorf("resolved compose stack missing expected service %q", expectedService)
	}
	if len(svc.Build) > 0 && string(svc.Build) != "null" {
		return fmt.Errorf("resolved %s compose service contains forbidden 'build' configuration", expectedService)
	}
	if svc.Image != appImg {
		return fmt.Errorf("resolved %s compose image does not match authoritative APP_IMAGE", expectedService)
	}
	if svc.User != "65532:65532" {
		return fmt.Errorf("resolved %s compose user must be 65532:65532 (got %q)", expectedService, svc.User)
	}
	if !svc.ReadOnly {
		return fmt.Errorf("resolved %s compose service must set read_only=true", expectedService)
	}
	if svc.Privileged || strings.EqualFold(svc.NetworkMode, "host") {
		return fmt.Errorf("resolved %s compose service contains forbidden privileged or host networking", expectedService)
	}
	if !slices.Contains(svc.CapDrop, "ALL") {
		return fmt.Errorf("resolved %s compose service must drop ALL capabilities", expectedService)
	}
	if !slices.Contains(svc.SecurityOpt, "no-new-privileges:true") {
		return fmt.Errorf("resolved %s compose service must enable no-new-privileges:true", expectedService)
	}

	graceSec, err := parseComposeGraceSeconds(svc.StopGracePeriod)
	if err != nil {
		return fmt.Errorf("resolved %s compose stop_grace_period invalid: %w", expectedService, err)
	}
	if graceSec < minGraceSec {
		return fmt.Errorf("resolved %s compose stop_grace_period (%ds) < required %ds (shutdown_timeout_seconds=%ds + 10s)",
			expectedService, graceSec, minGraceSec, cfgSummary.ShutdownTimeoutSec)
	}

	// Verify required read-only mounts and credential isolation structurally on the resolved service model.
	hasReadOnlyMount := func(targetPrefix string) bool {
		for _, v := range svc.Volumes {
			if (v.Target == targetPrefix || strings.HasPrefix(v.Target, targetPrefix+"/")) && v.ReadOnly {
				return true
			}
		}
		return false
	}

	if expectedService == "eventworks" {
		if envPtr, ok := svc.Environment["EVENTWORKS_BUSINESS_ENABLED"]; ok && envPtr != nil && strings.EqualFold(*envPtr, "true") {
			if !hasReadOnlyMount("/etc/eventworks/config.json") {
				return errors.New("resolved business compose service missing read-only /etc/eventworks/config.json mount")
			}
			if !hasReadOnlyMount("/etc/eventworks/schemas") {
				return errors.New("resolved business compose service missing read-only /etc/eventworks/schemas mount")
			}
		}
		if cfgSummary.NeedsCertMount {
			for _, dir := range cfgSummary.CertDirs {
				if !hasReadOnlyMount(dir) {
					return fmt.Errorf("config references TLS/CA file under %s but resolved compose service has no read-only mount covering it", dir)
				}
			}
		}
		if cfgSummary.DiagBearerTokenEnv != "" {
			if v, ok := svc.Environment[cfgSummary.DiagBearerTokenEnv]; !ok || v == nil || strings.TrimSpace(*v) == "" {
				return fmt.Errorf("diagnostics requires %s in resolved compose service environment", cfgSummary.DiagBearerTokenEnv)
			}
		}
		for k := range svc.Environment {
			if k == "EVENTWORKS_MIGRATOR_DSN" {
				return errors.New("resolved runtime compose service must not receive EVENTWORKS_MIGRATOR_DSN")
			}
		}
	} else if expectedService == "eventworks-migrate" {
		for k := range svc.Environment {
			if k == "EVENTWORKS_DATABASE_DSN" || strings.HasPrefix(k, "EVENTWORKS_KAFKA_") ||
				k == "EVENTWORKS_CURSOR_HMAC_SECRET" || strings.HasPrefix(k, "EVENTWORKS_DIAGNOSTICS_") {
				return fmt.Errorf("resolved migration compose service leaks forbidden runtime/ops env %q", k)
			}
		}
		if _, ok := svc.Environment["EVENTWORKS_MIGRATOR_DSN"]; !ok {
			return errors.New("resolved migration compose service missing EVENTWORKS_MIGRATOR_DSN")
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
		// Docker Compose JSON reports Duration in nanoseconds.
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

func validateK8sAppManifests(docs []map[string]any, appImg string, cfgSummary effectiveConfigSummary, minGraceSec int) error {
	var deployCount int
	var sawDiagService bool
	var diagServicePort int64

	for idx, doc := range docs {
		if err := checkNoPlaceholdersOrRFC5737(doc, fmt.Sprintf("app doc[%d]", idx)); err != nil {
			return err
		}
		kind := strField(doc, "kind")
		name := strField(mapField(doc, "metadata"), "name")

		switch kind {
		case "Secret", "StatefulSet", "DaemonSet", "Job":
			return fmt.Errorf("application manifests must not declare %s/%s", kind, name)

		case "Deployment":
			deployCount++
			if deployCount > 1 {
				return fmt.Errorf("application manifests must declare exactly 1 Deployment (found unexpected Deployment/%s)", name)
			}
			if err := validateK8sDeployment(doc, appImg, cfgSummary, minGraceSec); err != nil {
				return fmt.Errorf("Deployment/%s: %w", name, err)
			}

		case "Service":
			spec := mapField(doc, "spec")
			svcType := strField(spec, "type")
			if svcType == "NodePort" || svcType == "LoadBalancer" {
				return fmt.Errorf("Service/%s uses forbidden public type %q", name, svcType)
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
				return fmt.Errorf("ServiceAccount/%s must set automountServiceAccountToken=false", name)
			}

		case "Ingress":
			// F06-B: Inspect EVERY Ingress document, never stopping at the first!
			if err := validateK8sIngressNoDiagnostics(doc, cfgSummary.DiagPort); err != nil {
				return fmt.Errorf("Ingress/%s: %w", name, err)
			}
		}
	}

	if deployCount != 1 {
		return fmt.Errorf("application manifests must declare exactly 1 Deployment (found %d)", deployCount)
	}
	if cfgSummary.DiagAddr != "" && !cfgSummary.DiagLoopback {
		if !sawDiagService || (cfgSummary.DiagPort > 0 && diagServicePort != int64(cfgSummary.DiagPort)) {
			return fmt.Errorf("non-loopback diagnostics (%s) requires ClusterIP Service/eventworks-diagnostics matching port %d", cfgSummary.DiagAddr, cfgSummary.DiagPort)
		}
	}
	return nil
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

	// Reject any hostPath volume.
	for _, v := range sliceField(podSpec, "volumes") {
		vm, _ := v.(map[string]any)
		if vm != nil && vm["hostPath"] != nil {
			return errors.New("hostPath volumes are forbidden")
		}
	}

	containers := sliceField(podSpec, "containers")
	initContainers := sliceField(podSpec, "initContainers")
	if len(containers) == 0 {
		return errors.New("Deployment declares zero containers")
	}

	// Validate EVERY initContainer and EVERY container structurally (F06-B).
	for _, rawIC := range initContainers {
		ic, _ := rawIC.(map[string]any)
		if err := validateK8sContainerBaseline(ic, appImg, false); err != nil {
			return fmt.Errorf("initContainer/%s: %w", strField(ic, "name"), err)
		}
	}

	for _, rawC := range containers {
		c, _ := rawC.(map[string]any)
		cname := strField(c, "name")
		if err := validateK8sContainerBaseline(c, appImg, false); err != nil {
			return fmt.Errorf("container/%s: %w", cname, err)
		}
		if err := requireReadOnlyMount(c, "/etc/eventworks/config"); err != nil {
			return fmt.Errorf("container/%s: %w", cname, err)
		}
		if err := requireReadOnlyMount(c, "/etc/eventworks/schemas"); err != nil {
			return fmt.Errorf("container/%s: %w", cname, err)
		}
		if cfgSummary.NeedsCertMount {
			for _, dir := range cfgSummary.CertDirs {
				if err := requireReadOnlyMount(c, dir); err != nil {
					return fmt.Errorf("container/%s: config requires TLS/CA mount covering %s: %w", cname, dir, err)
				}
			}
		}
		// Reject migrator secret leakage in runtime container.
		for _, ev := range sliceField(c, "env") {
			em, _ := ev.(map[string]any)
			ename := strField(em, "name")
			if ename == "EVENTWORKS_MIGRATOR_DSN" {
				return fmt.Errorf("container/%s must not reference EVENTWORKS_MIGRATOR_DSN", cname)
			}
			skRef := mapField(mapField(em, "valueFrom"), "secretKeyRef")
			if strField(skRef, "name") == "eventworks-migrator-secrets" {
				return fmt.Errorf("container/%s must not reference eventworks-migrator-secrets", cname)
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
	}
	return nil
}

func validateK8sMigrateManifests(docs []map[string]any, appImg string) error {
	var jobCount int
	for idx, doc := range docs {
		if err := checkNoPlaceholdersOrRFC5737(doc, fmt.Sprintf("migrate doc[%d]", idx)); err != nil {
			return err
		}
		kind := strField(doc, "kind")
		name := strField(mapField(doc, "metadata"), "name")

		switch kind {
		case "Deployment", "Secret", "StatefulSet", "DaemonSet", "Ingress":
			return fmt.Errorf("migration manifests must not declare %s/%s", kind, name)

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
			if err := validateK8sPodSecurityAndGrace(podSpec, 35); err != nil {
				return fmt.Errorf("Job/%s: %w", name, err)
			}
			for _, v := range sliceField(podSpec, "volumes") {
				vm, _ := v.(map[string]any)
				if vm != nil && vm["hostPath"] != nil {
					return fmt.Errorf("Job/%s must not use hostPath volumes", name)
				}
			}
			containers := sliceField(podSpec, "containers")
			if len(containers) != 1 {
				return fmt.Errorf("Job/%s must declare exactly 1 container (found %d)", name, len(containers))
			}
			for _, rawIC := range sliceField(podSpec, "initContainers") {
				ic, _ := rawIC.(map[string]any)
				if err := validateK8sContainerBaseline(ic, appImg, true); err != nil {
					return fmt.Errorf("Job/%s initContainer/%s: %w", name, strField(ic, "name"), err)
				}
			}
			c, _ := containers[0].(map[string]any)
			if err := validateK8sContainerBaseline(c, appImg, true); err != nil {
				return fmt.Errorf("Job/%s container/%s: %w", name, strField(c, "name"), err)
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

	if isMigrate {
		for _, ev := range sliceField(c, "env") {
			em, _ := ev.(map[string]any)
			ename := strField(em, "name")
			if ename == "EVENTWORKS_DATABASE_DSN" || strings.HasPrefix(ename, "EVENTWORKS_KAFKA_") ||
				ename == "EVENTWORKS_CURSOR_HMAC_SECRET" || strings.HasPrefix(ename, "EVENTWORKS_DIAGNOSTICS_") {
				return fmt.Errorf("migration container must not inherit runtime/ops env %q", ename)
			}
			skRef := mapField(mapField(em, "valueFrom"), "secretKeyRef")
			if strField(skRef, "name") == "eventworks-runtime-secrets" {
				return errors.New("migration container must not reference eventworks-runtime-secrets")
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

func validateK8sIngressNoDiagnostics(doc map[string]any, diagPort int) error {
	spec := mapField(doc, "spec")
	for _, r := range sliceField(spec, "rules") {
		rm, _ := r.(map[string]any)
		for _, p := range sliceField(mapField(rm, "http"), "paths") {
			pm, _ := p.(map[string]any)
			svc := mapField(mapField(pm, "backend"), "service")
			svcName := strField(svc, "name")
			portMap := mapField(svc, "port")
			portName := strField(portMap, "name")
			portNum, _ := intField(portMap, "number")
			if strings.Contains(strings.ToLower(svcName), "diagnostics") ||
				strings.EqualFold(portName, "diagnostics") ||
				portNum == 9090 ||
				(diagPort > 0 && portNum == int64(diagPort)) {
				return fmt.Errorf("exposes protected diagnostics backend (service=%q port=%v/%q)", svcName, portNum, portName)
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
	flag.StringVar(&opts.ConfigFile, "config", "", "Path to effective business config JSON")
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
