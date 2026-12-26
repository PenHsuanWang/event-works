package archtest_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/PenHsuanWang/event-works/internal/config"
)

func repoRootDir(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	return root
}

func readRepoFile(t *testing.T, rel string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(repoRootDir(t), filepath.FromSlash(rel)))
	if err != nil {
		t.Fatalf("read %s: %v", rel, err)
	}
	return string(b)
}

func renderKustomize(t *testing.T, relDir string) string {
	t.Helper()
	if _, err := exec.LookPath("kubectl"); err != nil {
		t.Skipf("kubectl not found on PATH; cannot render Kustomize directory %s", relDir)
	}
	cmd := exec.Command("kubectl", "kustomize", relDir)
	cmd.Dir = repoRootDir(t)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("kubectl kustomize %s failed: %v\n%s", relDir, err, string(out))
	}
	return string(out)
}

func stripYAMLComments(raw string) string {
	var out []string
	for _, line := range strings.Split(raw, "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "#") {
			continue
		}
		out = append(out, line)
	}
	return strings.Join(out, "\n")
}

func splitYAMLDocs(raw string) []string {
	var docs []string
	var cur []string
	for _, line := range strings.Split(raw, "\n") {
		if strings.TrimSpace(line) == "---" {
			if len(cur) > 0 {
				docs = append(docs, strings.Join(cur, "\n"))
				cur = nil
			}
			continue
		}
		cur = append(cur, line)
	}
	if len(cur) > 0 {
		docs = append(docs, strings.Join(cur, "\n"))
	}
	return docs
}

func docKindAndName(doc string) (string, string) {
	var kind, name string
	inMeta := false
	for _, line := range strings.Split(doc, "\n") {
		if strings.HasPrefix(line, "kind:") {
			kind = strings.TrimSpace(strings.TrimPrefix(line, "kind:"))
		}
		if strings.HasPrefix(line, "metadata:") {
			inMeta = true
			continue
		}
		if inMeta {
			if len(line) > 0 && line[0] != ' ' {
				inMeta = false
				continue
			}
			if strings.HasPrefix(line, "  name:") {
				name = strings.TrimSpace(strings.TrimPrefix(line, "  name:"))
			}
		}
	}
	return kind, name
}

func extractIndentedBlock(doc, header string) string {
	lines := strings.Split(doc, "\n")
	for i, line := range lines {
		if strings.TrimSpace(line) == header {
			baseIndent := len(line) - len(strings.TrimLeft(line, " "))
			var out []string
			for j := i + 1; j < len(lines); j++ {
				l := lines[j]
				if strings.TrimSpace(l) == "" {
					out = append(out, "")
					continue
				}
				indent := len(l) - len(strings.TrimLeft(l, " "))
				if indent <= baseIndent {
					break
				}
				trimLen := baseIndent + 2
				if trimLen > len(l) {
					trimLen = len(l)
				}
				out = append(out, l[trimLen:])
			}
			return strings.TrimSpace(strings.Join(out, "\n"))
		}
	}
	return ""
}

func TestPR07DockerfileAndDockerignoreHardening(t *testing.T) {
	df := readRepoFile(t, "Dockerfile")
	requiredDF := []string{
		"ARG GO_BUILDER_IMAGE=golang:1.27.5-bookworm",
		"ARG RUNTIME_BASE_IMAGE=debian:bookworm-slim",
		"FROM ${GO_BUILDER_IMAGE} AS build",
		"FROM ${RUNTIME_BASE_IMAGE}",
		"RUN go mod download && go mod verify",
		"COPY migrations ./migrations",
		"CGO_ENABLED=0 go build -trimpath",
		"org.opencontainers.image.version=",
		"org.opencontainers.image.revision=",
		"org.opencontainers.image.created=",
		"ca-certificates",
		"USER 65532:65532",
		"EVENTWORKS_BUSINESS_ENABLED=false",
		`ENTRYPOINT ["/usr/local/bin/eventworks"]`,
	}
	for _, want := range requiredDF {
		if !strings.Contains(df, want) {
			t.Fatalf("Dockerfile missing required hardening directive: %q", want)
		}
	}

	di := readRepoFile(t, ".dockerignore")
	requiredDI := []string{
		"\n*\n",
		"!go.mod",
		"!go.sum",
		"!cmd/**",
		"!internal/**",
		"!migrations/**",
		"**/*.key",
		"**/*.pem",
		"**/*.crt",
		"**/.env",
	}
	for _, want := range requiredDI {
		if !strings.Contains("\n"+di, want) {
			t.Fatalf(".dockerignore missing required allowlist/exclusion rule: %q", want)
		}
	}
}

func TestPR07ComposeApplicationOnlyReleaseArtifactAndCAMounts(t *testing.T) {
	base := readRepoFile(t, "compose.yaml")
	release := readRepoFile(t, "compose.release.yaml")
	business := readRepoFile(t, "compose.business.yaml")
	migrate := readRepoFile(t, "compose.migrate.yaml")
	caRuntime := readRepoFile(t, "compose.ca.runtime.yaml")
	caMigrate := readRepoFile(t, "compose.ca.migrate.yaml")

	for name, content := range map[string]string{
		"compose.yaml":          base,
		"compose.release.yaml":  release,
		"compose.business.yaml": business,
		"compose.migrate.yaml":  migrate,
	} {
		clean := stripYAMLComments(content)
		for _, forbidden := range []string{"image: postgres", "image: bitnami/kafka", "image: apache/kafka", "privileged: true", "network_mode: host"} {
			if strings.Contains(strings.ToLower(clean), forbidden) {
				t.Fatalf("%s violates application-only / security policy with %q", name, forbidden)
			}
		}
		for _, required := range []string{`user: "65532:65532"`, "read_only: true", "stop_grace_period: 35s"} {
			if !strings.Contains(clean, required) {
				t.Fatalf("%s missing required security/grace setting %q", name, required)
			}
		}
		if name != "compose.business.yaml" {
			for _, listReq := range []string{"- ALL", "no-new-privileges:true"} {
				if !strings.Contains(clean, listReq) {
					t.Fatalf("%s missing required security list setting %q", name, listReq)
				}
			}
		}
	}

	// F03/F03-A: Release Compose, Business Compose, and Migration Compose must NOT rebuild implicitly.
	for name, content := range map[string]string{
		"compose.release.yaml":  release,
		"compose.business.yaml": business,
		"compose.migrate.yaml":  migrate,
	} {
		clean := stripYAMLComments(content)
		if strings.Contains(clean, "build:") {
			t.Fatalf("%s must consume single reviewed EVENTWORKS_IMAGE without implicit build:", name)
		}
		if !strings.Contains(clean, "${EVENTWORKS_IMAGE:?") {
			t.Fatalf("%s must require explicit EVENTWORKS_IMAGE", name)
		}
	}

	// F06-A: Separate runtime vs migration CA overrides so neither can inject the other service.
	cleanCARuntime := stripYAMLComments(caRuntime)
	if !strings.Contains(cleanCARuntime, "eventworks:") || strings.Contains(cleanCARuntime, "eventworks-migrate:") {
		t.Fatalf("compose.ca.runtime.yaml must declare ONLY eventworks service")
	}
	if !strings.Contains(cleanCARuntime, "SSL_CERT_FILE") || !strings.Contains(cleanCARuntime, "/etc/eventworks/certs/ca-bundle.crt:ro") {
		t.Fatalf("compose.ca.runtime.yaml missing required private CA mount directives")
	}
	cleanCAMigrate := stripYAMLComments(caMigrate)
	if !strings.Contains(cleanCAMigrate, "eventworks-migrate:") || strings.Contains(cleanCAMigrate, "\n  eventworks:\n") {
		t.Fatalf("compose.ca.migrate.yaml must declare ONLY eventworks-migrate service")
	}
	if !strings.Contains(cleanCAMigrate, "SSL_CERT_FILE") || !strings.Contains(cleanCAMigrate, "/etc/eventworks/certs/ca-bundle.crt:ro") {
		t.Fatalf("compose.ca.migrate.yaml missing required private CA mount directives")
	}

	// F03-A & F06-A: Validate ALL 6 supported Compose combinations via actual `docker compose config`.
	if _, err := exec.LookPath("docker"); err == nil {
		root := repoRootDir(t)
		appImg := "registry.internal/event-works@sha256:00000000000000000000000000000000000000000000000000000000000000aa"
		composeEnv := []string{
			"PATH=" + os.Getenv("PATH"),
			"EVENTWORKS_IMAGE=" + appImg,
			"EVENTWORKS_CONFIG_HOST_PATH=/tmp/test-config.json",
			"EVENTWORKS_CA_BUNDLE_HOST_PATH=/tmp/test-ca.crt",
			"EVENTWORKS_DATABASE_DSN=postgres://ew_runtime:pw@db.internal:5432/eventworks?sslmode=verify-full",
			"EVENTWORKS_MIGRATOR_DSN=postgres://ew_migrator:pw@db.internal:5432/eventworks?sslmode=verify-full",
			"EVENTWORKS_KAFKA_SASL_USERNAME=ew-user",
			"EVENTWORKS_KAFKA_SASL_PASSWORD=ew-pass",
			"EVENTWORKS_CURSOR_HMAC_SECRET=0123456789abcdef0123456789abcdef",
		}
		combos := []struct {
			name        string
			files       []string
			wantService string
			forbidSvc   string
			wantBuild   bool
		}{
			{"dev_foundation", []string{"compose.yaml"}, "eventworks", "eventworks-migrate", true},
			{"release_foundation", []string{"compose.release.yaml"}, "eventworks", "eventworks-migrate", false},
			{"release_business", []string{"compose.release.yaml", "compose.business.yaml"}, "eventworks", "eventworks-migrate", false},
			{"release_business_ca", []string{"compose.release.yaml", "compose.business.yaml", "compose.ca.runtime.yaml"}, "eventworks", "eventworks-migrate", false},
			{"release_migrate", []string{"compose.migrate.yaml"}, "eventworks-migrate", "eventworks", false},
			{"release_migrate_ca", []string{"compose.migrate.yaml", "compose.ca.migrate.yaml"}, "eventworks-migrate", "eventworks", false},
		}
		for _, cb := range combos {
			t.Run("compose_config_"+cb.name, func(t *testing.T) {
				args := []string{"compose"}
				for _, f := range cb.files {
					args = append(args, "-f", f)
				}
				args = append(args, "config")
				cmd := exec.Command("docker", args...)
				cmd.Dir = root
				cmd.Env = composeEnv
				out, err := cmd.CombinedOutput()
				if err != nil {
					t.Fatalf("docker compose config failed for %s: %v\n%s", cb.name, err, string(out))
				}
				resolved := string(out)
				if !strings.Contains(resolved, "  "+cb.wantService+":\n") {
					t.Fatalf("%s missing expected service %s:\n%s", cb.name, cb.wantService, resolved)
				}
				if strings.Contains(resolved, "  "+cb.forbidSvc+":\n") {
					t.Fatalf("%s unexpectedly injected service %s:\n%s", cb.name, cb.forbidSvc, resolved)
				}
				if !cb.wantBuild && strings.Contains(resolved, "build:") {
					t.Fatalf("%s release stack must not contain build:", cb.name)
				}
				if !strings.Contains(resolved, "image: "+appImg) {
					t.Fatalf("%s did not resolve exact EVENTWORKS_IMAGE %s", cb.name, appImg)
				}
			})
		}
	}

	if !strings.Contains(stripYAMLComments(base), `EVENTWORKS_BUSINESS_ENABLED: "false"`) || !strings.Contains(stripYAMLComments(base), `"127.0.0.1:8080:8080"`) {
		t.Fatalf("compose.yaml must preserve default-off Foundation loopback profile")
	}
	if !strings.Contains(stripYAMLComments(business), `EVENTWORKS_BUSINESS_ENABLED: "true"`) || !strings.Contains(stripYAMLComments(business), ":ro") {
		t.Fatalf("compose.business.yaml must explicitly enable business mode with read-only mounts")
	}
	if !strings.Contains(stripYAMLComments(migrate), "- migrate") || !strings.Contains(stripYAMLComments(migrate), "EVENTWORKS_MIGRATOR_DSN") {
		t.Fatalf("compose.migrate.yaml must invoke migrate with EVENTWORKS_MIGRATOR_DSN")
	}
	for _, forbiddenInMigrate := range []string{"EVENTWORKS_DATABASE_DSN", "EVENTWORKS_KAFKA_", "EVENTWORKS_CURSOR_HMAC_SECRET", "EVENTWORKS_DIAGNOSTICS_"} {
		if strings.Contains(stripYAMLComments(migrate), forbiddenInMigrate) {
			t.Fatalf("compose.migrate.yaml must not inherit runtime/Kafka/ops credential %q", forbiddenInMigrate)
		}
	}

	graceRe := regexp.MustCompile(`stop_grace_period:\s*(\d+)s`)
	m := graceRe.FindStringSubmatch(stripYAMLComments(business))
	if len(m) != 2 {
		t.Fatalf("compose.business.yaml missing parseable stop_grace_period")
	}
	graceSec, _ := strconv.Atoi(m[1])
	if graceSec < 35 {
		t.Fatalf("compose stop_grace_period=%ds must provide >=10s margin over 25s ShutdownTimeout", graceSec)
	}
}

func TestPR07RenderedKubernetesManifestsSecurityAndIsolation(t *testing.T) {
	overlays := []struct {
		dir             string
		expectBusiness  string
		expectNamespace string
	}{
		{"deploy/kubernetes/base", "false", ""},
		{"deploy/kubernetes/overlays/dev", "false", "eventworks-dev"},
		{"deploy/kubernetes/overlays/staging", "true", "eventworks-staging"},
	}

	rootDir := repoRootDir(t)
	var parsedShutdownSeconds int

	for _, ov := range overlays {
		t.Run(ov.dir, func(t *testing.T) {
			rendered := renderKustomize(t, ov.dir)
			docs := splitYAMLDocs(rendered)
			if len(docs) == 0 {
				t.Fatalf("no YAML documents rendered for %s", ov.dir)
			}

			var sawDeployment, sawService, sawDiagService, sawSA, sawNetPol, sawConfigMap bool
			for _, doc := range docs {
				kind, name := docKindAndName(doc)
				for _, forbiddenKind := range []string{"StatefulSet", "DaemonSet", "Secret", "Job"} {
					if kind == forbiddenKind {
						t.Fatalf("%s must not render %s (%s); migration Jobs and Secrets stay separate", ov.dir, kind, name)
					}
				}
				for _, forbiddenSnippet := range []string{
					"privileged: true",
					"hostNetwork: true",
					"hostPath:",
					"type: NodePort",
					"type: LoadBalancer",
					"automountServiceAccountToken: true",
				} {
					if strings.Contains(doc, forbiddenSnippet) {
						t.Fatalf("%s (%s/%s) contains forbidden directive %q", ov.dir, kind, name, forbiddenSnippet)
					}
				}
				if ov.expectNamespace != "" && !strings.Contains(doc, "namespace: "+ov.expectNamespace) {
					t.Fatalf("%s (%s/%s) missing expected namespace %s", ov.dir, kind, name, ov.expectNamespace)
				}

				switch kind {
				case "ServiceAccount":
					sawSA = true
					if !strings.Contains(doc, "automountServiceAccountToken: false") {
						t.Fatalf("%s ServiceAccount must disable automountServiceAccountToken", ov.dir)
					}
				case "ConfigMap":
					if name == "eventworks-config" {
						sawConfigMap = true
						cfgJSON := extractIndentedBlock(doc, "config.json: |")
						if cfgJSON == "" {
							t.Fatalf("%s eventworks-config missing config.json block", ov.dir)
						}
						parsed, err := config.ParseBusinessConfigJSON([]byte(cfgJSON), rootDir, func(k string) (string, bool) {
							if k == "EVENTWORKS_CURSOR_HMAC_SECRET" {
								return "0123456789abcdef0123456789abcdef", true
							}
							return "", false
						})
						if err != nil {
							t.Fatalf("%s embedded config.json failed strict business config validation: %v", ov.dir, err)
						}
						if parsed.Diagnostics.Addr != "" || parsed.Diagnostics.EnablePprof {
							t.Fatalf("%s embedded config.json must keep diagnostics disabled by default", ov.dir)
						}
						parsedShutdownSeconds = int(parsed.Runtime.ShutdownTimeout.Seconds())
					}
				case "Deployment":
					sawDeployment = true
					requiredDeploy := []string{
						"replicas: 1",
						"type: Recreate",
						"terminationGracePeriodSeconds: 40",
						"automountServiceAccountToken: false",
						"runAsNonRoot: true",
						"runAsUser: 65532",
						"runAsGroup: 65532",
						"allowPrivilegeEscalation: false",
						"readOnlyRootFilesystem: true",
						"type: RuntimeDefault",
						"- ALL",
						"path: /healthz",
						"path: /readyz",
						"mountPath: /etc/eventworks/certs",
						"name: eventworks-ca-bundle",
						"name: EVENTWORKS_BUSINESS_ENABLED\n          value: \"" + ov.expectBusiness + "\"",
					}
					for _, req := range requiredDeploy {
						if !strings.Contains(doc, req) {
							t.Fatalf("%s Deployment missing required security/rollout/CA setting:\n%s", ov.dir, req)
						}
					}
					if ov.expectBusiness == "true" && strings.Contains(doc, "secretKeyRef:\n              key: database_dsn\n              name: eventworks-runtime-secrets\n              optional: true") {
						t.Fatalf("%s business-enabled Deployment must require non-optional runtime Secret refs", ov.dir)
					}
				case "Service":
					if name == "eventworks" {
						sawService = true
						if !strings.Contains(doc, "type: ClusterIP") || !strings.Contains(doc, "port: 8080") {
							t.Fatalf("%s eventworks Service must be ClusterIP:8080", ov.dir)
						}
					}
					if name == "eventworks-diagnostics" {
						sawDiagService = true
						if !strings.Contains(doc, "type: ClusterIP") || !strings.Contains(doc, "port: 9090") {
							t.Fatalf("%s eventworks-diagnostics Service must be isolated ClusterIP:9090", ov.dir)
						}
					}
				case "NetworkPolicy":
					sawNetPol = true
					for _, req := range []string{"port: 53", "port: 5432", "port: 9093", "port: 443", "port: 8080", "port: 9090"} {
						if !strings.Contains(doc, req) {
							t.Fatalf("%s runtime NetworkPolicy missing expected port rule %q", ov.dir, req)
						}
					}
				}
			}
			if !sawDeployment || !sawService || !sawDiagService || !sawSA || !sawNetPol || !sawConfigMap {
				t.Fatalf("%s missing required resources (deploy=%v svc=%v diagSvc=%v sa=%v netpol=%v cm=%v)",
					ov.dir, sawDeployment, sawService, sawDiagService, sawSA, sawNetPol, sawConfigMap)
			}
			if parsedShutdownSeconds == 0 || 40 < parsedShutdownSeconds+10 {
				t.Fatalf("K8s terminationGracePeriodSeconds (40s) must exceed parsed shutdown_timeout_seconds (%ds) by >=10s", parsedShutdownSeconds)
			}
		})
	}

	ingressTpl := stripYAMLComments(readRepoFile(t, "deploy/kubernetes/overlays/staging/ingress-tls.template.yaml"))
	if strings.Contains(ingressTpl, "eventworks-diagnostics") || strings.Contains(ingressTpl, "9090") {
		t.Fatalf("optional TLS Ingress template must never expose eventworks-diagnostics")
	}

	t.Run("deploy/kubernetes/migrate", func(t *testing.T) {
		rendered := renderKustomize(t, "deploy/kubernetes/migrate")
		docs := splitYAMLDocs(rendered)
		var sawJob, sawSA, sawNetPol bool
		for _, doc := range docs {
			kind, name := docKindAndName(doc)
			if kind == "Deployment" || kind == "Secret" || kind == "StatefulSet" {
				t.Fatalf("migrate kustomization must not render %s (%s)", kind, name)
			}
			switch kind {
			case "ServiceAccount":
				sawSA = true
				if name != "eventworks-migrator" || !strings.Contains(doc, "automountServiceAccountToken: false") {
					t.Fatalf("migrate ServiceAccount invalid: %s", name)
				}
			case "Job":
				sawJob = true
				requiredJob := []string{
					"backoffLimit: 0",
					"activeDeadlineSeconds: 120",
					"serviceAccountName: eventworks-migrator",
					"automountServiceAccountToken: false",
					"runAsNonRoot: true",
					"runAsUser: 65532",
					"runAsGroup: 65532",
					"allowPrivilegeEscalation: false",
					"readOnlyRootFilesystem: true",
					"type: RuntimeDefault",
					"- ALL",
					"- migrate",
					"name: eventworks-migrator-secrets",
					"optional: false",
					"mountPath: /etc/eventworks/certs",
					"name: eventworks-ca-bundle",
				}
				for _, req := range requiredJob {
					if !strings.Contains(doc, req) {
						t.Fatalf("migrate Job missing required directive %q", req)
					}
				}
				for _, forbidden := range []string{
					"eventworks-runtime-secrets",
					"EVENTWORKS_DATABASE_DSN",
					"EVENTWORKS_KAFKA_",
					"EVENTWORKS_CURSOR_HMAC_SECRET",
					"EVENTWORKS_DIAGNOSTICS_",
				} {
					if strings.Contains(doc, forbidden) {
						t.Fatalf("migrate Job must not reference runtime/Kafka/ops credential %q", forbidden)
					}
				}
			case "NetworkPolicy":
				sawNetPol = true
				if !strings.Contains(doc, "ingress: []") || !strings.Contains(doc, "port: 5432") || !strings.Contains(doc, "port: 53") {
					t.Fatalf("migrate NetworkPolicy must restrict to empty ingress and PG+DNS egress only")
				}
				for _, forbiddenPort := range []string{"port: 9093", "port: 443", "port: 4318", "port: 8080", "port: 9090"} {
					if strings.Contains(doc, forbiddenPort) {
						t.Fatalf("migrate NetworkPolicy must not allow %q", forbiddenPort)
					}
				}
			}
		}
		if !sawJob || !sawSA || !sawNetPol {
			t.Fatalf("migrate kustomization missing resources (job=%v sa=%v netpol=%v)", sawJob, sawSA, sawNetPol)
		}
	})
}

func TestPR07EffectiveReleasePreflightF03F06F08(t *testing.T) {
	root := repoRootDir(t)
	script := filepath.Join(root, "scripts", "release-preflight.sh")
	tmpDir := t.TempDir()

	appDigest := "registry.internal/event-works@sha256:00000000000000000000000000000000000000000000000000000000000000aa"
	otherDigest := "registry.internal/event-works@sha256:00000000000000000000000000000000000000000000000000000000000000bb"

	goodEnv := []string{
		"PATH=" + os.Getenv("PATH"),
		"GO_BUILDER_IMAGE=golang@sha256:0000000000000000000000000000000000000000000000000000000000000001",
		"RUNTIME_BASE_IMAGE=debian@sha256:0000000000000000000000000000000000000000000000000000000000000002",
		"APP_IMAGE=" + appDigest,
		"BUILD_VERSION=0.7.0-rc1",
		"GIT_COMMIT=3475eb40d184ab5e3f8e2dacdd42c1a7eada4274",
		"BUILD_TIME=2026-12-25T00:00:00Z",
	}

	writeTmp := func(name, content string) string {
		p := filepath.Join(tmpDir, name)
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
		return p
	}

	// Build clean rendered manifests by substituting template placeholders with synthetic approved test values.
	sanitizeTemplate := func(raw, img string) string {
		s := strings.ReplaceAll(raw, "ghcr.io/OWNER/event-works@sha256:REPLACE_ME_WITH_VERIFIED_IMAGE_DIGEST", img)
		s = strings.ReplaceAll(s, "example.invalid", "staging.internal")
		s = strings.ReplaceAll(s, "CHANGE_ME_VIA_SECRET", "FROM_SECRET")
		s = strings.ReplaceAll(s, "198.51.100.10/32", "10.20.1.10/32")
		s = strings.ReplaceAll(s, "198.51.100.64/26", "10.20.2.64/26")
		s = strings.ReplaceAll(s, "203.0.113.10/32", "10.20.3.10/32")
		s = strings.ReplaceAll(s, "203.0.113.20/32", "10.20.3.20/32")
		return s
	}

	renderedStagingRaw := renderKustomize(t, "deploy/kubernetes/overlays/staging")
	renderedMigrateRaw := renderKustomize(t, "deploy/kubernetes/migrate")

	// Add a private CA file path inside the sanitized staging manifest's ConfigMap
	// so ONE consistent effective configuration binds --config, Compose, and K8s (F06-C).
	cleanAppRaw := strings.Replace(
		sanitizeTemplate(renderedStagingRaw, appDigest),
		`"require_tls": true`,
		`"require_tls": true, "ca_cert_file": "/etc/eventworks/certs/ca-bundle.crt"`,
		1,
	)
	cleanAppManifest := writeTmp("clean-app.yaml", cleanAppRaw)
	cleanMigManifest := writeTmp("clean-mig.yaml", sanitizeTemplate(renderedMigrateRaw, appDigest))
	mismatchMigManifest := writeTmp("mismatch-mig.yaml", sanitizeTemplate(renderedMigrateRaw, otherDigest))
	templateAppManifest := writeTmp("template-app.yaml", renderedStagingRaw)

	// Extract the exact embedded config.json from cleanAppRaw so --config matches K8s ConfigMap identically.
	extractEmbeddedCfg := func(manifest string) string {
		marker := "  config.json: |\n"
		idx := strings.Index(manifest, marker)
		if idx < 0 {
			t.Fatalf("config.json block not found in rendered manifest")
		}
		rest := manifest[idx+len(marker):]
		var lines []string
		for _, line := range strings.Split(rest, "\n") {
			if strings.HasPrefix(line, "    ") {
				lines = append(lines, line[4:])
			} else if strings.TrimSpace(line) == "" {
				lines = append(lines, "")
			} else {
				break
			}
		}
		return strings.TrimRight(strings.Join(lines, "\n"), "\n")
	}

	cleanCfg := writeTmp("clean-cfg.json", extractEmbeddedCfg(cleanAppRaw))
	highShutdownCfg := writeTmp("high-shutdown.json", `{
		"config_generation": 1,
		"runtime": {"shutdown_timeout_seconds": 35}
	}`)
	unsafeDiagCfg := writeTmp("unsafe-diag.json", `{
		"config_generation": 1,
		"diagnostics": {"addr": ":9090", "enable_pprof": false}
	}`)
	badIngressManifest := writeTmp("bad-ingress.yaml", sanitizeTemplate(renderedStagingRaw, appDigest)+`
---
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: bad-ingress
spec:
  rules:
    - http:
        paths:
          - path: /metrics
            pathType: Prefix
            backend:
              service:
                name: eventworks-diagnostics
                port:
                  number: 9090
`)
	// F03-A: Additional unexpected sidecar image inside Deployment (even though primary matches APP_IMAGE).
	extraSidecarManifest := writeTmp("extra-sidecar.yaml", strings.Replace(
		sanitizeTemplate(renderedStagingRaw, appDigest),
		"      containers:\n",
		"      initContainers:\n      - name: rogue-init\n        image: "+otherDigest+"\n      containers:\n",
		1,
	))
	// F03-A: Compose override forcing a different image reference.
	overriddenImgCompose := writeTmp("override-img.yaml", `services:
  eventworks:
    image: `+otherDigest+`
`)
	// F03-A: Mixed build + image release Compose file.
	mixedBuildCompose := writeTmp("mixed-build.yaml", `services:
  eventworks:
    image: `+appDigest+`
    build: .
    user: "65532:65532"
    read_only: true
    cap_drop: [ALL]
    security_opt: [no-new-privileges:true]
    stop_grace_period: 35s
`)
	// F06-A: Non-loopback diagnostics with TLS+bearer env in config but NOT wired into Deployment env.
	unwiredDiagCfg := writeTmp("unwired-diag.json", `{
		"config_generation": 1,
		"diagnostics": {
			"addr": ":9090",
			"tls_cert_file": "/etc/eventworks/certs/diag.crt",
			"tls_key_file": "/etc/eventworks/certs/diag.key",
			"bearer_token_env": "EVENTWORKS_DIAGNOSTICS_BEARER_TOKEN"
		}
	}`)

	withGoEnv := func(env []string) []string {
		out := append([]string(nil), env...)
		for _, k := range []string{"HOME", "GOCACHE", "GOPATH", "GOMODCACHE", "GOROOT"} {
			if v := os.Getenv(k); v != "" {
				out = append(out, k+"="+v)
			}
		}
		return out
	}

	runPreflight := func(env []string, args ...string) (string, error) {
		// Explicitly pass --offline-conformance for offline repository fixture tests (F06-B).
		cmd := exec.Command("bash", append([]string{script, "--offline-conformance"}, args...)...)
		cmd.Env = withGoEnv(env)
		out, err := cmd.CombinedOutput()
		return string(out), err
	}

	// F06-B: Effective release preflight (without --offline-conformance) MUST reject
	// missing required Compose environment values rather than injecting synthetic defaults.
	t.Run("f06b_effective_mode_without_offline_flag_rejects_missing_compose_env", func(t *testing.T) {
		cmd := exec.Command("bash", script,
			"--compose-file", filepath.Join(root, "compose.release.yaml"),
			"--compose-file", filepath.Join(root, "compose.business.yaml"),
		)
		cmd.Env = withGoEnv(goodEnv)
		out, err := cmd.CombinedOutput()
		if err == nil {
			t.Fatalf("effective release preflight MUST reject missing required Compose env vars, got PASS:\n%s", string(out))
		}
	})

	conflictingEnv := append(append([]string(nil), goodEnv...), "EVENTWORKS_IMAGE="+otherDigest)

	// Negative cases (all MUST fail closed).
	negCases := []struct {
		name string
		env  []string
		args []string
	}{
		{
			name: "tag_only_app_image_rejected",
			env: []string{
				"PATH=" + os.Getenv("PATH"),
				"GO_BUILDER_IMAGE=golang@sha256:0000000000000000000000000000000000000000000000000000000000000001",
				"RUNTIME_BASE_IMAGE=debian@sha256:0000000000000000000000000000000000000000000000000000000000000002",
				"APP_IMAGE=registry.internal/event-works:v0.7.0",
				"BUILD_VERSION=0.7.0-rc1",
				"GIT_COMMIT=3475eb40d184ab5e3f8e2dacdd42c1a7eada4274",
				"BUILD_TIME=2026-12-25T00:00:00Z",
			},
		},
		{
			name: "f03a_conflicting_app_image_and_eventworks_image_rejected",
			env:  conflictingEnv,
			args: []string{"--compose-file", filepath.Join(root, "compose.release.yaml")},
		},
		{
			name: "f03a_overridden_compose_image_rejected",
			env:  goodEnv,
			args: []string{"--compose-file", filepath.Join(root, "compose.release.yaml"), "--compose-file", overriddenImgCompose},
		},
		{
			name: "f03a_mixed_build_and_image_compose_rejected",
			env:  goodEnv,
			args: []string{"--compose-file", mixedBuildCompose},
		},
		{
			name: "f03a_extra_unexpected_k8s_initcontainer_image_rejected",
			env:  goodEnv,
			args: []string{"--rendered-manifests", extraSidecarManifest},
		},
		{
			name: "f06a_runtime_compose_merged_with_migrate_ca_rejected",
			env:  goodEnv,
			args: []string{"--compose-file", filepath.Join(root, "compose.release.yaml"), "--compose-file", filepath.Join(root, "compose.ca.migrate.yaml")},
		},
		{
			name: "f06a_migrate_compose_merged_with_runtime_ca_rejected",
			env:  goodEnv,
			args: []string{"--compose-migrate", filepath.Join(root, "compose.migrate.yaml"), "--compose-migrate", filepath.Join(root, "compose.ca.runtime.yaml")},
		},
		{
			name: "f06a_unwired_diagnostics_bearer_secret_env_rejected",
			env:  goodEnv,
			args: []string{"--config", unwiredDiagCfg, "--rendered-manifests", cleanAppManifest},
		},
		{
			name: "placeholder_example_config_rejected",
			env:  goodEnv,
			args: []string{"--config", filepath.Join(root, "docs/design/draft/business-config.example.json")},
		},
		{
			name: "template_staging_with_rfc5737_and_placeholders_rejected",
			env:  goodEnv,
			args: []string{"--rendered-manifests", templateAppManifest},
		},
		{
			name: "compose_dev_with_build_rejected_in_release_preflight",
			env:  goodEnv,
			args: []string{"--compose-file", filepath.Join(root, "compose.yaml")},
		},
		{
			name: "effective_shutdown_margin_violated_in_compose",
			env:  goodEnv,
			args: []string{"--config", highShutdownCfg, "--compose-file", filepath.Join(root, "compose.release.yaml")},
		},
		{
			name: "effective_shutdown_margin_violated_in_kubernetes",
			env:  goodEnv,
			args: []string{"--config", highShutdownCfg, "--rendered-manifests", cleanAppManifest},
		},
		{
			name: "mismatched_app_image_between_deployment_and_migration_job",
			env:  goodEnv,
			args: []string{"--rendered-manifests", cleanAppManifest, "--migrate-manifests", mismatchMigManifest},
		},
		{
			name: "ca_cert_file_without_compose_ca_mount_rejected",
			env:  goodEnv,
			args: []string{"--config", cleanCfg, "--compose-file", filepath.Join(root, "compose.release.yaml"), "--compose-file", filepath.Join(root, "compose.business.yaml")},
		},
		{
			name: "non_loopback_diagnostics_without_tls_and_bearer_rejected",
			env:  goodEnv,
			args: []string{"--config", unsafeDiagCfg},
		},
		{
			name: "ingress_exposing_diagnostics_rejected",
			env:  goodEnv,
			args: []string{"--rendered-manifests", badIngressManifest},
		},
	}

	for _, tc := range negCases {
		t.Run(tc.name, func(t *testing.T) {
			if out, err := runPreflight(tc.env, tc.args...); err == nil {
				t.Fatalf("expected preflight failure for %s, got PASS:\n%s", tc.name, out)
			}
		})
	}

	// Positive case: single qualified APP_IMAGE across Compose release + business + runtime CA + migrate + migrate CA AND K8s app + migrate.
	out, err := runPreflight(
		goodEnv,
		"--config", cleanCfg,
		"--compose-file", filepath.Join(root, "compose.release.yaml"),
		"--compose-file", filepath.Join(root, "compose.business.yaml"),
		"--compose-file", filepath.Join(root, "compose.ca.runtime.yaml"),
		"--compose-migrate", filepath.Join(root, "compose.migrate.yaml"),
		"--compose-migrate", filepath.Join(root, "compose.ca.migrate.yaml"),
		"--rendered-manifests", cleanAppManifest,
		"--migrate-manifests", cleanMigManifest,
	)
	if err != nil {
		t.Fatalf("expected full effective release preflight to PASS: %v\n%s", err, out)
	}
}
