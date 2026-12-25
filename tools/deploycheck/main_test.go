package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func repoRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	return root
}

func baseReleaseEnv(appImg string) map[string]string {
	return map[string]string{
		"PATH":               os.Getenv("PATH"),
		"GO_BUILDER_IMAGE":   "golang@sha256:0000000000000000000000000000000000000000000000000000000000000001",
		"RUNTIME_BASE_IMAGE": "debian@sha256:0000000000000000000000000000000000000000000000000000000000000002",
		"APP_IMAGE":          appImg,
		"BUILD_VERSION":      "0.7.0-rc1",
		"GIT_COMMIT":         "3475eb40d184ab5e3f8e2dacdd42c1a7eada4274",
		"BUILD_TIME":         "2026-12-25T00:00:00Z",
	}
}

func renderCleanKustomize(t *testing.T, relDir, appImg string) string {
	t.Helper()
	if _, err := exec.LookPath("kubectl"); err != nil {
		t.Skip("kubectl not available")
	}
	cmd := exec.Command("kubectl", "kustomize", relDir)
	cmd.Dir = repoRoot(t)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("kubectl kustomize %s: %v\n%s", relDir, err, string(out))
	}
	s := string(out)
	s = strings.ReplaceAll(s, "ghcr.io/OWNER/event-works@sha256:REPLACE_ME_WITH_VERIFIED_IMAGE_DIGEST", appImg)
	s = strings.ReplaceAll(s, "example.invalid", "staging.internal")
	s = strings.ReplaceAll(s, "CHANGE_ME_VIA_SECRET", "FROM_SECRET")
	s = strings.ReplaceAll(s, "198.51.100.10/32", "10.20.1.10/32")
	s = strings.ReplaceAll(s, "198.51.100.64/26", "10.20.2.64/26")
	s = strings.ReplaceAll(s, "203.0.113.10/32", "10.20.3.10/32")
	s = strings.ReplaceAll(s, "203.0.113.20/32", "10.20.3.20/32")
	return s
}

func TestF06BEffectivePreflightIntegrityAndNegativeControls(t *testing.T) {
	root := repoRoot(t)
	tmp := t.TempDir()
	appImg := "registry.internal/event-works@sha256:00000000000000000000000000000000000000000000000000000000000000aa"

	writeTmp := func(name, body string) string {
		p := filepath.Join(tmp, name)
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
		return p
	}

	cleanAppRaw := renderCleanKustomize(t, "deploy/kubernetes/overlays/staging", appImg)
	cleanMigRaw := renderCleanKustomize(t, "deploy/kubernetes/migrate", appImg)
	cleanApp := writeTmp("clean-app.yaml", cleanAppRaw)
	cleanMig := writeTmp("clean-mig.yaml", cleanMigRaw)
	cleanCfg := writeTmp("clean-cfg.json", `{
		"config_generation": 1,
		"postgres": {"require_tls": true, "ca_cert_file": "/etc/eventworks/certs/ca-bundle.crt"},
		"runtime": {"shutdown_timeout_seconds": 25},
		"diagnostics": {"addr": "", "enable_pprof": false}
	}`)

	// 1. Effective mode MUST fail when required Business Compose env vars are missing (NO synthetic fallback!).
	t.Run("effective_mode_rejects_missing_required_compose_env", func(t *testing.T) {
		_, err := Validate(Options{
			OfflineConformance: false,
			ComposeFiles:       []string{filepath.Join(root, "compose.release.yaml"), filepath.Join(root, "compose.business.yaml")},
			Env:                baseReleaseEnv(appImg),
		})
		if err == nil {
			t.Fatalf("effective release preflight must fail closed when required Compose env vars are absent")
		}
	})

	// 2. Credential non-disclosure: failure output must NEVER leak DSN/password from env.
	t.Run("compose_validation_failure_never_prints_credentials", func(t *testing.T) {
		env := baseReleaseEnv(appImg)
		env["EVENTWORKS_CONFIG_HOST_PATH"] = cleanCfg
		env["EVENTWORKS_DATABASE_DSN"] = "postgres://ew_runtime:SUPER_SECRET_DSN_999@db.internal:5432/eventworks?sslmode=verify-full"
		env["EVENTWORKS_KAFKA_SASL_USERNAME"] = "ew-user"
		env["EVENTWORKS_KAFKA_SASL_PASSWORD"] = "SUPER_SECRET_KAFKA_999"
		env["EVENTWORKS_CURSOR_HMAC_SECRET"] = "0123456789abcdef0123456789abcdef"
		// Deliberately trigger failure via high shutdown_timeout_seconds > 35s grace.
		highCfg := writeTmp("high-sd.json", `{"config_generation":1,"runtime":{"shutdown_timeout_seconds":35}}`)
		_, err := Validate(Options{
			OfflineConformance: false,
			ConfigFile:         highCfg,
			ComposeFiles:       []string{filepath.Join(root, "compose.release.yaml"), filepath.Join(root, "compose.business.yaml")},
			Env:                env,
		})
		if err == nil {
			t.Fatalf("expected shutdown margin failure")
		}
		if strings.Contains(err.Error(), "SUPER_SECRET_DSN_999") || strings.Contains(err.Error(), "SUPER_SECRET_KAFKA_999") {
			t.Fatalf("preflight error leaked credentials: %v", err)
		}
	})

	// 3. Second unexpected Deployment rejected structurally.
	t.Run("second_unexpected_deployment_rejected", func(t *testing.T) {
		secondDeploy := cleanAppRaw + `
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: rogue-worker
spec:
  replicas: 1
  strategy:
    type: Recreate
  template:
    spec:
      containers:
      - name: rogue
        image: ` + appImg + `
`
		p := writeTmp("two-deploys.yaml", secondDeploy)
		if _, err := Validate(Options{RenderedManifests: p, Env: baseReleaseEnv(appImg)}); err == nil {
			t.Fatalf("expected second unexpected Deployment to be rejected")
		}
	})

	// 4. Security setting present in primary container but missing in second container in SAME Deployment.
	t.Run("missing_security_setting_in_second_container_rejected", func(t *testing.T) {
		extraContainer := strings.Replace(cleanAppRaw, "      volumes:\n", `      - name: insecure-helper
        image: `+appImg+`
        securityContext:
          allowPrivilegeEscalation: true
          readOnlyRootFilesystem: false
      volumes:
`, 1)
		p := writeTmp("insecure-second-container.yaml", extraContainer)
		if _, err := Validate(Options{RenderedManifests: p, Env: baseReleaseEnv(appImg)}); err == nil {
			t.Fatalf("expected missing securityContext on second container to be rejected even though first container is compliant")
		}
	})

	// 5. Missing readOnly: true on /etc/eventworks/schemas volumeMount rejected structurally.
	t.Run("writable_schemas_mount_rejected", func(t *testing.T) {
		writableMount := strings.Replace(cleanAppRaw, "        - mountPath: /etc/eventworks/schemas\n          name: schemas\n          readOnly: true", "        - mountPath: /etc/eventworks/schemas\n          name: schemas\n          readOnly: false", 1)
		if writableMount == cleanAppRaw {
			// Handle alternative Kustomize key ordering.
			writableMount = strings.Replace(cleanAppRaw, "readOnly: true", "readOnly: false", 1)
		}
		p := writeTmp("writable-mount.yaml", writableMount)
		if _, err := Validate(Options{RenderedManifests: p, Env: baseReleaseEnv(appImg)}); err == nil {
			t.Fatalf("expected non-readOnly mount to be rejected")
		}
	})

	// 6. Plaintext or optional diagnostics Secret reference rejected.
	t.Run("plaintext_diagnostics_bearer_env_rejected", func(t *testing.T) {
		diagCfg := writeTmp("diag-cfg.json", `{
			"config_generation": 1,
			"diagnostics": {
				"addr": ":9090",
				"tls_cert_file": "/etc/eventworks/certs/diag.crt",
				"tls_key_file": "/etc/eventworks/certs/diag.key",
				"bearer_token_env": "EVENTWORKS_DIAGNOSTICS_BEARER_TOKEN"
			}
		}`)
		plaintextEnvDeploy := strings.Replace(cleanAppRaw, "        - name: EVENTWORKS_HTTP_ADDR\n", "        - name: EVENTWORKS_DIAGNOSTICS_BEARER_TOKEN\n          value: plaintext-secret-not-allowed\n        - name: EVENTWORKS_HTTP_ADDR\n", 1)
		p := writeTmp("plaintext-diag.yaml", plaintextEnvDeploy)
		if _, err := Validate(Options{ConfigFile: diagCfg, RenderedManifests: p, Env: baseReleaseEnv(appImg)}); err == nil {
			t.Fatalf("expected plaintext diagnostics bearer token env to be rejected")
		}
	})

	// 6b. Diagnostics TLS material mounted from a ConfigMap (not a Secret) rejected,
	// while valid non-optional Secret volume + secretKeyRef bearer token PASSES.
	t.Run("diagnostics_tls_non_secret_volume_rejected_and_valid_secret_passes", func(t *testing.T) {
		diagCfg := writeTmp("diag-tls-cfg.json", `{
			"config_generation": 1,
			"diagnostics": {
				"addr": ":9090",
				"tls_cert_file": "/etc/eventworks/diag-tls/tls.crt",
				"tls_key_file": "/etc/eventworks/diag-tls/tls.key",
				"bearer_token_env": "EVENTWORKS_DIAGNOSTICS_BEARER_TOKEN"
			}
		}`)
		withBearer := strings.Replace(cleanAppRaw, "        - name: EVENTWORKS_HTTP_ADDR\n",
			"        - name: EVENTWORKS_DIAGNOSTICS_BEARER_TOKEN\n          valueFrom:\n            secretKeyRef:\n              name: eventworks-diagnostics-secrets\n              key: bearer_token\n              optional: false\n        - name: EVENTWORKS_HTTP_ADDR\n", 1)
		withMount := strings.Replace(withBearer, "        - mountPath: /etc/eventworks/schemas\n",
			"        - mountPath: /etc/eventworks/diag-tls\n          name: diag-tls\n          readOnly: true\n        - mountPath: /etc/eventworks/schemas\n", 1)

		// Negative: backed by ConfigMap instead of Secret.
		badVol := strings.Replace(withMount, "      volumes:\n",
			"      volumes:\n      - name: diag-tls\n        configMap:\n          name: wrong-cm\n", 1)
		pBad := writeTmp("diag-tls-cm.yaml", badVol)
		if _, err := Validate(Options{ConfigFile: diagCfg, RenderedManifests: pBad, Env: baseReleaseEnv(appImg)}); err == nil {
			t.Fatalf("expected diagnostics TLS mounted from ConfigMap to be rejected")
		}

		// Negative: backed by optional Secret.
		optVol := strings.Replace(withMount, "      volumes:\n",
			"      volumes:\n      - name: diag-tls\n        secret:\n          secretName: eventworks-diagnostics-tls\n          optional: true\n", 1)
		pOpt := writeTmp("diag-tls-opt.yaml", optVol)
		if _, err := Validate(Options{ConfigFile: diagCfg, RenderedManifests: pOpt, Env: baseReleaseEnv(appImg)}); err == nil {
			t.Fatalf("expected optional diagnostics TLS Secret volume to be rejected")
		}

		// Positive: non-optional Secret volume + non-optional secretKeyRef + existing ClusterIP Service.
		goodVol := strings.Replace(withMount, "      volumes:\n",
			"      volumes:\n      - name: diag-tls\n        secret:\n          secretName: eventworks-diagnostics-tls\n          optional: false\n", 1)
		pGood := writeTmp("diag-tls-good.yaml", goodVol)
		if _, err := Validate(Options{ConfigFile: diagCfg, RenderedManifests: pGood, Env: baseReleaseEnv(appImg)}); err != nil {
			t.Fatalf("expected valid diagnostics Secret volume + secretKeyRef to pass, got: %v", err)
		}
	})

	// 6c. Conflicting effective shutdown_timeout_seconds vs K8s terminationGracePeriodSeconds rejected.
	t.Run("conflicting_effective_shutdown_and_termination_grace_rejected", func(t *testing.T) {
		highShutdown := writeTmp("high-shutdown.json", `{"config_generation":1,"runtime":{"shutdown_timeout_seconds":35}}`)
		if _, err := Validate(Options{ConfigFile: highShutdown, RenderedManifests: cleanApp, Env: baseReleaseEnv(appImg)}); err == nil {
			t.Fatalf("expected terminationGracePeriodSeconds < shutdown_timeout_seconds+10s to be rejected")
		}
	})

	// 7. SECOND Ingress document routing to eventworks-diagnostics MUST be caught (first Ingress is benign).
	t.Run("second_ingress_exposing_diagnostics_rejected", func(t *testing.T) {
		twoIngresses := cleanAppRaw + `
---
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: public-api
spec:
  rules:
  - host: api.staging.internal
    http:
      paths:
      - path: /
        pathType: Prefix
        backend:
          service:
            name: eventworks
            port:
              name: http
---
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: accidental-diag-ingress
spec:
  rules:
  - host: diag.staging.internal
    http:
      paths:
      - path: /metrics
        pathType: Prefix
        backend:
          service:
            name: eventworks-diagnostics
            port:
              number: 9090
`
		p := writeTmp("two-ingresses.yaml", twoIngresses)
		if _, err := Validate(Options{RenderedManifests: p, Env: baseReleaseEnv(appImg)}); err == nil {
			t.Fatalf("expected second Ingress exposing eventworks-diagnostics to be rejected")
		}
	})

	// 8. Positive effective mode pass when ALL real required env vars are explicitly provided.
	t.Run("effective_mode_passes_with_explicit_env_and_valid_artifacts", func(t *testing.T) {
		env := baseReleaseEnv(appImg)
		env["EVENTWORKS_CONFIG_HOST_PATH"] = cleanCfg
		env["EVENTWORKS_CA_BUNDLE_HOST_PATH"] = writeTmp("ca.crt", "synthetic-ca")
		env["EVENTWORKS_DATABASE_DSN"] = "postgres://ew_runtime:pw@db.internal:5432/eventworks?sslmode=verify-full"
		env["EVENTWORKS_MIGRATOR_DSN"] = "postgres://ew_migrator:pw@db.internal:5432/eventworks?sslmode=verify-full"
		env["EVENTWORKS_KAFKA_SASL_USERNAME"] = "ew-user"
		env["EVENTWORKS_KAFKA_SASL_PASSWORD"] = "ew-pass"
		env["EVENTWORKS_CURSOR_HMAC_SECRET"] = "0123456789abcdef0123456789abcdef"

		msg, err := Validate(Options{
			OfflineConformance:  false,
			ConfigFile:          cleanCfg,
			ComposeFiles:        []string{filepath.Join(root, "compose.release.yaml"), filepath.Join(root, "compose.business.yaml"), filepath.Join(root, "compose.ca.runtime.yaml")},
			ComposeMigrateFiles: []string{filepath.Join(root, "compose.migrate.yaml"), filepath.Join(root, "compose.ca.migrate.yaml")},
			RenderedManifests:   cleanApp,
			MigrateManifests:    cleanMig,
			Env:                 env,
		})
		if err != nil {
			t.Fatalf("expected effective release preflight PASS, got: %v", err)
		}
		if !strings.Contains(msg, "EFFECTIVE_RELEASE_PREFLIGHT") {
			t.Fatalf("expected EFFECTIVE_RELEASE_PREFLIGHT mode label, got: %s", msg)
		}
	})
}
