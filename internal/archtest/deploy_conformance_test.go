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

func TestPR07ComposeApplicationOnlyAndShutdownBudget(t *testing.T) {
	base := readRepoFile(t, "compose.yaml")
	business := readRepoFile(t, "compose.business.yaml")
	migrate := readRepoFile(t, "compose.migrate.yaml")

	for name, content := range map[string]string{
		"compose.yaml":          base,
		"compose.business.yaml": business,
		"compose.migrate.yaml":  migrate,
	} {
		// Application-only topology: never provision PostgreSQL or Kafka servers.
		for _, forbidden := range []string{"image: postgres", "image: bitnami/kafka", "image: apache/kafka", "privileged: true", "network_mode: host"} {
			if strings.Contains(strings.ToLower(content), forbidden) {
				t.Fatalf("%s violates application-only / security policy with %q", name, forbidden)
			}
		}
		for _, required := range []string{`user: "65532:65532"`, "read_only: true", "- ALL", "no-new-privileges:true", "stop_grace_period: 35s"} {
			if !strings.Contains(content, required) {
				t.Fatalf("%s missing required security/grace setting %q", name, required)
			}
		}
	}

	if !strings.Contains(base, `EVENTWORKS_BUSINESS_ENABLED: "false"`) || !strings.Contains(base, `"127.0.0.1:8080:8080"`) {
		t.Fatalf("compose.yaml must preserve default-off Foundation loopback profile")
	}
	if !strings.Contains(business, `EVENTWORKS_BUSINESS_ENABLED: "true"`) || !strings.Contains(business, ":ro") {
		t.Fatalf("compose.business.yaml must explicitly enable business mode with read-only mounts")
	}
	if !strings.Contains(migrate, "- migrate") || !strings.Contains(migrate, "EVENTWORKS_MIGRATOR_DSN") {
		t.Fatalf("compose.migrate.yaml must invoke migrate with EVENTWORKS_MIGRATOR_DSN")
	}
	for _, forbiddenInMigrate := range []string{"EVENTWORKS_DATABASE_DSN", "EVENTWORKS_KAFKA_", "EVENTWORKS_CURSOR_HMAC_SECRET", "EVENTWORKS_DIAGNOSTICS_"} {
		if strings.Contains(migrate, forbiddenInMigrate) {
			t.Fatalf("compose.migrate.yaml must not inherit runtime/Kafka/ops credential %q", forbiddenInMigrate)
		}
	}

	// Verify Compose stop_grace_period exceeds candidate business ShutdownTimeout (25s).
	graceRe := regexp.MustCompile(`stop_grace_period:\s*(\d+)s`)
	m := graceRe.FindStringSubmatch(business)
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
				// Forbidden kinds / workload escapes.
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
						"name: EVENTWORKS_BUSINESS_ENABLED\n          value: \"" + ov.expectBusiness + "\"",
					}
					for _, req := range requiredDeploy {
						if !strings.Contains(doc, req) {
							t.Fatalf("%s Deployment missing required security/rollout setting:\n%s", ov.dir, req)
						}
					}
					if ov.expectBusiness == "true" && strings.Contains(doc, "optional: true") {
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

	// Verify optional TLS Ingress template never exposes diagnostics service.
	ingressTpl := stripYAMLComments(readRepoFile(t, "deploy/kubernetes/overlays/staging/ingress-tls.template.yaml"))
	if strings.Contains(ingressTpl, "eventworks-diagnostics") || strings.Contains(ingressTpl, "9090") {
		t.Fatalf("optional TLS Ingress template must never expose eventworks-diagnostics")
	}

	// Verify separate pre-deployment Migration Job & narrower NetworkPolicy.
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

func TestPR07ReleasePreflightGateRejectsTagsAndPlaceholders(t *testing.T) {
	root := repoRootDir(t)
	script := filepath.Join(root, "scripts", "release-preflight.sh")

	goodEnv := []string{
		"PATH=" + os.Getenv("PATH"),
		"GO_BUILDER_IMAGE=golang@sha256:0000000000000000000000000000000000000000000000000000000000000001",
		"RUNTIME_BASE_IMAGE=debian@sha256:0000000000000000000000000000000000000000000000000000000000000002",
		"BUILD_VERSION=0.7.0-rc1",
		"GIT_COMMIT=3475eb40d184ab5e3f8e2dacdd42c1a7eada4274",
		"BUILD_TIME=2026-12-25T00:00:00Z",
	}

	// 1. Tag-only builder image fails closed.
	cmdTag := exec.Command("bash", script)
	cmdTag.Env = []string{
		"PATH=" + os.Getenv("PATH"),
		"GO_BUILDER_IMAGE=golang:1.27.5-bookworm",
		"RUNTIME_BASE_IMAGE=debian@sha256:0000000000000000000000000000000000000000000000000000000000000002",
		"BUILD_VERSION=0.7.0-rc1",
		"GIT_COMMIT=3475eb40d184ab5e3f8e2dacdd42c1a7eada4274",
		"BUILD_TIME=2026-12-25T00:00:00Z",
	}
	if out, err := cmdTag.CombinedOutput(); err == nil {
		t.Fatalf("expected tag-only GO_BUILDER_IMAGE to fail preflight; output: %s", string(out))
	}

	// 2. Template business config with example.invalid / CHANGE_ME fails preflight.
	cmdPlaceholderCfg := exec.Command("bash", script, "--config", filepath.Join(root, "docs/design/draft/business-config.example.json"))
	cmdPlaceholderCfg.Env = goodEnv
	if out, err := cmdPlaceholderCfg.CombinedOutput(); err == nil {
		t.Fatalf("expected placeholder business-config.example.json to fail preflight; output: %s", string(out))
	}

	// 3. Rendered staging template with ghcr.io/OWNER & example.invalid fails preflight.
	renderedStaging := renderKustomize(t, "deploy/kubernetes/overlays/staging")
	tmpManifest := filepath.Join(t.TempDir(), "staging.yaml")
	if err := os.WriteFile(tmpManifest, []byte(renderedStaging), 0o600); err != nil {
		t.Fatalf("write temp staging manifest: %v", err)
	}
	cmdPlaceholderManifest := exec.Command("bash", script, "--rendered-manifests", tmpManifest)
	cmdPlaceholderManifest.Env = goodEnv
	if out, err := cmdPlaceholderManifest.CombinedOutput(); err == nil {
		t.Fatalf("expected placeholder rendered staging manifest to fail preflight; output: %s", string(out))
	}

	// 4. Clean digest-pinned inputs with non-placeholder config succeed.
	tmpCleanCfg := filepath.Join(t.TempDir(), "clean.json")
	if err := os.WriteFile(tmpCleanCfg, []byte(`{"config_generation":1,"http_addr":":8080"}`), 0o600); err != nil {
		t.Fatalf("write clean config: %v", err)
	}
	cmdGood := exec.Command("bash", script, "--config", tmpCleanCfg)
	cmdGood.Env = goodEnv
	if out, err := cmdGood.CombinedOutput(); err != nil {
		t.Fatalf("expected valid release preflight to pass: %v\n%s", err, string(out))
	}
}
