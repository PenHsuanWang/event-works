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

func extractK8sConfigJSON(t *testing.T, manifestYAML string) string {
	t.Helper()
	docs, err := parseYAMLDocuments(manifestYAML)
	if err != nil {
		t.Fatalf("parseYAMLDocuments: %v", err)
	}
	for _, doc := range docs {
		if strField(doc, "kind") == "ConfigMap" && strField(mapField(doc, "metadata"), "name") == "eventworks-config" {
			cfg := strField(mapField(doc, "data"), "config.json")
			if cfg == "" {
				t.Fatalf("ConfigMap/eventworks-config missing data.config.json")
			}
			return cfg
		}
	}
	t.Fatalf("ConfigMap/eventworks-config not found in manifest")
	return ""
}

func TestF06BAndF06CEffectivePreflightBindingTopologyAndYAMLBounds(t *testing.T) {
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
	// Bound canonical business config matching Kubernetes ConfigMap/eventworks-config verbatim.
	cleanEmbeddedJSON := extractK8sConfigJSON(t, cleanAppRaw)
	cleanCfg := writeTmp("clean-cfg.json", cleanEmbeddedJSON)
	caFile := writeTmp("ca.crt", "synthetic-ca-bundle")

	// Variant of cleanAppRaw + cleanCfg that references a private CA cert under /etc/eventworks/certs/.
	caAppRaw := strings.Replace(cleanAppRaw,
		`"require_tls": true`,
		`"require_tls": true, "ca_cert_file": "/etc/eventworks/certs/ca-bundle.crt"`,
		1,
	)
	caApp := writeTmp("ca-app.yaml", caAppRaw)
	caCfg := writeTmp("ca-cfg.json", extractK8sConfigJSON(t, caAppRaw))

	effectiveComposeEnv := func(cfgHostPath string) map[string]string {
		env := baseReleaseEnv(appImg)
		env["EVENTWORKS_CONFIG_HOST_PATH"] = cfgHostPath
		env["EVENTWORKS_CA_BUNDLE_HOST_PATH"] = caFile
		env["EVENTWORKS_DATABASE_DSN"] = "postgres://ew_runtime:SUPER_SECRET_DSN_999@db.internal:5432/eventworks?sslmode=verify-full"
		env["EVENTWORKS_MIGRATOR_DSN"] = "postgres://ew_migrator:SUPER_SECRET_MIG_999@db.internal:5432/eventworks?sslmode=verify-full"
		env["EVENTWORKS_KAFKA_SASL_USERNAME"] = "ew-user"
		env["EVENTWORKS_KAFKA_SASL_PASSWORD"] = "SUPER_SECRET_KAFKA_999"
		env["EVENTWORKS_CURSOR_HMAC_SECRET"] = "0123456789abcdef0123456789abcdef"
		return env
	}

	// --- F06-B retained negative controls ---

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

	t.Run("compose_validation_failure_never_prints_credentials", func(t *testing.T) {
		highCfg := writeTmp("high-sd-compose.json", strings.Replace(cleanEmbeddedJSON, `"shutdown_timeout_seconds": 25`, `"shutdown_timeout_seconds": 35`, 1))
		_, err := Validate(Options{
			OfflineConformance: false,
			ConfigFile:         highCfg,
			ComposeFiles:       []string{filepath.Join(root, "compose.release.yaml"), filepath.Join(root, "compose.business.yaml")},
			Env:                effectiveComposeEnv(highCfg),
		})
		if err == nil {
			t.Fatalf("expected shutdown margin failure")
		}
		if strings.Contains(err.Error(), "SUPER_SECRET_DSN_999") || strings.Contains(err.Error(), "SUPER_SECRET_KAFKA_999") {
			t.Fatalf("preflight error leaked credentials: %v", err)
		}
	})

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
			t.Fatalf("expected missing securityContext on second container to be rejected")
		}
	})

	t.Run("writable_schemas_mount_rejected", func(t *testing.T) {
		writableMount := strings.Replace(cleanAppRaw, "        - mountPath: /etc/eventworks/schemas\n          name: schemas\n          readOnly: true", "        - mountPath: /etc/eventworks/schemas\n          name: schemas\n          readOnly: false", 1)
		if writableMount == cleanAppRaw {
			writableMount = strings.Replace(cleanAppRaw, "readOnly: true", "readOnly: false", 1)
		}
		p := writeTmp("writable-mount.yaml", writableMount)
		if _, err := Validate(Options{RenderedManifests: p, Env: baseReleaseEnv(appImg)}); err == nil {
			t.Fatalf("expected non-readOnly mount to be rejected")
		}
	})

	t.Run("diagnostics_tls_non_secret_volume_rejected_and_valid_secret_passes", func(t *testing.T) {
		diagEnabledApp := strings.Replace(cleanAppRaw,
			`"diagnostics": {
        "addr": "",
        "enable_pprof": false
      }`,
			`"diagnostics": {
        "addr": ":9090",
        "tls_cert_file": "/etc/eventworks/diag-tls/tls.crt",
        "tls_key_file": "/etc/eventworks/diag-tls/tls.key",
        "bearer_token_env": "EVENTWORKS_DIAGNOSTICS_BEARER_TOKEN",
        "enable_pprof": false
      }`,
			1,
		)
		if diagEnabledApp == cleanAppRaw {
			t.Fatalf("failed to patch embedded diagnostics config in ConfigMap")
		}
		// Plaintext bearer env rejected.
		plaintextEnvDeploy := strings.Replace(diagEnabledApp, "        - name: EVENTWORKS_HTTP_ADDR\n",
			"        - name: EVENTWORKS_DIAGNOSTICS_BEARER_TOKEN\n          value: plaintext-secret-not-allowed\n        - name: EVENTWORKS_HTTP_ADDR\n", 1)
		if _, err := Validate(Options{RenderedManifests: writeTmp("plaintext-diag.yaml", plaintextEnvDeploy), Env: baseReleaseEnv(appImg)}); err == nil {
			t.Fatalf("expected plaintext diagnostics bearer token env to be rejected")
		}

		withBearer := strings.Replace(diagEnabledApp, "        - name: EVENTWORKS_HTTP_ADDR\n",
			"        - name: EVENTWORKS_DIAGNOSTICS_BEARER_TOKEN\n          valueFrom:\n            secretKeyRef:\n              name: eventworks-diagnostics-secrets\n              key: bearer_token\n              optional: false\n        - name: EVENTWORKS_HTTP_ADDR\n", 1)
		withMount := strings.Replace(withBearer, "        - mountPath: /etc/eventworks/schemas\n",
			"        - mountPath: /etc/eventworks/diag-tls\n          name: diag-tls\n          readOnly: true\n        - mountPath: /etc/eventworks/schemas\n", 1)

		// Negative: TLS backed by ConfigMap instead of Secret.
		badVol := strings.Replace(withMount, "      volumes:\n",
			"      volumes:\n      - name: diag-tls\n        configMap:\n          name: wrong-cm\n", 1)
		if _, err := Validate(Options{RenderedManifests: writeTmp("diag-tls-cm.yaml", badVol), Env: baseReleaseEnv(appImg)}); err == nil {
			t.Fatalf("expected diagnostics TLS mounted from ConfigMap to be rejected")
		}

		// Negative: TLS backed by optional Secret.
		optVol := strings.Replace(withMount, "      volumes:\n",
			"      volumes:\n      - name: diag-tls\n        secret:\n          secretName: eventworks-diagnostics-tls\n          optional: true\n", 1)
		if _, err := Validate(Options{RenderedManifests: writeTmp("diag-tls-opt.yaml", optVol), Env: baseReleaseEnv(appImg)}); err == nil {
			t.Fatalf("expected optional diagnostics TLS Secret volume to be rejected")
		}

		// Positive: non-optional Secret volume + non-optional secretKeyRef + matching embedded ConfigMap.
		goodVol := strings.Replace(withMount, "      volumes:\n",
			"      volumes:\n      - name: diag-tls\n        secret:\n          secretName: eventworks-diagnostics-tls\n          optional: false\n", 1)
		if _, err := Validate(Options{RenderedManifests: writeTmp("diag-tls-good.yaml", goodVol), Env: baseReleaseEnv(appImg)}); err != nil {
			t.Fatalf("expected valid diagnostics Secret volume + secretKeyRef to pass, got: %v", err)
		}
	})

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
		if _, err := Validate(Options{RenderedManifests: writeTmp("two-ingresses.yaml", twoIngresses), Env: baseReleaseEnv(appImg)}); err == nil {
			t.Fatalf("expected second Ingress exposing eventworks-diagnostics to be rejected")
		}
	})

	// --- F06-C mandatory new negative regressions ---

	t.Run("f06c_external_config_differs_from_compose_mounted_config_rejected", func(t *testing.T) {
		mountedDiff := writeTmp("mounted-diff.json", strings.Replace(cleanEmbeddedJSON, `"config_generation": 1`, `"config_generation": 2`, 1))
		_, err := Validate(Options{
			OfflineConformance: false,
			ConfigFile:         cleanCfg,
			ComposeFiles:       []string{filepath.Join(root, "compose.release.yaml"), filepath.Join(root, "compose.business.yaml")},
			Env:                effectiveComposeEnv(mountedDiff),
		})
		if err == nil {
			t.Fatalf("expected mismatch between --config and actual Compose-mounted config to be rejected")
		}
	})

	t.Run("f06c_external_config_differs_from_k8s_configmap_rejected", func(t *testing.T) {
		otherCfg := writeTmp("other-k8s-cfg.json", strings.Replace(cleanEmbeddedJSON, `"config_generation": 1`, `"config_generation": 9`, 1))
		_, err := Validate(Options{
			OfflineConformance: false,
			ConfigFile:         otherCfg,
			RenderedManifests:  cleanApp,
			Env:                baseReleaseEnv(appImg),
		})
		if err == nil {
			t.Fatalf("expected mismatch between --config and actual Kubernetes ConfigMap config to be rejected")
		}
	})

	t.Run("f06c_missing_actual_compose_config_bind_source_rejected", func(t *testing.T) {
		missingPath := filepath.Join(tmp, "does-not-exist-config.json")
		_, err := Validate(Options{
			OfflineConformance: false,
			ComposeFiles:       []string{filepath.Join(root, "compose.release.yaml"), filepath.Join(root, "compose.business.yaml")},
			Env:                effectiveComposeEnv(missingPath),
		})
		if err == nil {
			t.Fatalf("expected missing Compose-mounted config source file to be rejected")
		}
	})

	t.Run("f06c_actual_shutdown_exceeds_grace_despite_shorter_external_config_rejected", func(t *testing.T) {
		// Compose: mounted config has shutdown_timeout_seconds=35 (> 35s grace - 10s), while --config has 25.
		mountedHigh := writeTmp("mounted-high-sd.json", strings.Replace(cleanEmbeddedJSON, `"shutdown_timeout_seconds": 25`, `"shutdown_timeout_seconds": 35`, 1))
		if _, err := Validate(Options{
			OfflineConformance: false,
			ConfigFile:         cleanCfg, // shorter 25s
			ComposeFiles:       []string{filepath.Join(root, "compose.release.yaml"), filepath.Join(root, "compose.business.yaml")},
			Env:                effectiveComposeEnv(mountedHigh),
		}); err == nil {
			t.Fatalf("expected Compose actual high shutdown_timeout_seconds to fail even with shorter --config")
		}
		// Compose without --config at all must ALSO fail against actual mounted config!
		if _, err := Validate(Options{
			OfflineConformance: false,
			ComposeFiles:       []string{filepath.Join(root, "compose.release.yaml"), filepath.Join(root, "compose.business.yaml")},
			Env:                effectiveComposeEnv(mountedHigh),
		}); err == nil {
			t.Fatalf("expected Compose actual high shutdown_timeout_seconds to fail when --config omitted")
		}

		// Kubernetes: ConfigMap has shutdown_timeout_seconds=35 (> 40s grace - 10s), while --config has 25.
		k8sHigh := writeTmp("k8s-high-sd.yaml", strings.Replace(cleanAppRaw, `"shutdown_timeout_seconds": 25`, `"shutdown_timeout_seconds": 35`, 1))
		if _, err := Validate(Options{
			OfflineConformance: false,
			ConfigFile:         cleanCfg,
			RenderedManifests:  k8sHigh,
			Env:                baseReleaseEnv(appImg),
		}); err == nil {
			t.Fatalf("expected K8s actual high shutdown_timeout_seconds in ConfigMap to fail even with shorter --config")
		}
		// Kubernetes without --config must ALSO fail!
		if _, err := Validate(Options{
			OfflineConformance: false,
			RenderedManifests:  k8sHigh,
			Env:                baseReleaseEnv(appImg),
		}); err == nil {
			t.Fatalf("expected K8s actual high shutdown_timeout_seconds in ConfigMap to fail when --config omitted")
		}
	})

	t.Run("f06c_effective_preflight_without_deployment_artifacts_rejected", func(t *testing.T) {
		if _, err := Validate(Options{OfflineConformance: false, Env: baseReleaseEnv(appImg)}); err == nil {
			t.Fatalf("effective release preflight with zero deployment artifacts must be rejected")
		}
		if _, err := Validate(Options{OfflineConformance: false, ConfigFile: cleanCfg, Env: baseReleaseEnv(appImg)}); err == nil {
			t.Fatalf("effective release preflight with --config only and zero deployment artifacts must be rejected")
		}
	})

	t.Run("f06c_empty_application_and_migration_manifests_rejected", func(t *testing.T) {
		emptyFile := writeTmp("empty.yaml", "# only comments\n---\n")
		if _, err := Validate(Options{OfflineConformance: false, RenderedManifests: emptyFile, Env: baseReleaseEnv(appImg)}); err == nil {
			t.Fatalf("empty application manifest must be rejected, not silently skipped")
		}
		if _, err := Validate(Options{OfflineConformance: false, MigrateManifests: emptyFile, Env: baseReleaseEnv(appImg)}); err == nil {
			t.Fatalf("empty migration manifest must be rejected, not silently skipped")
		}
	})

	t.Run("f06c_unexpected_pod_and_cronjob_rejected", func(t *testing.T) {
		withPod := cleanAppRaw + `
---
apiVersion: v1
kind: Pod
metadata:
  name: rogue-pod
spec:
  containers:
  - name: rogue
    image: ` + appImg + `
`
		if _, err := Validate(Options{RenderedManifests: writeTmp("with-pod.yaml", withPod), Env: baseReleaseEnv(appImg)}); err == nil {
			t.Fatalf("unexpected Pod in application manifests must be rejected")
		}

		withCronJob := cleanAppRaw + `
---
apiVersion: batch/v1
kind: CronJob
metadata:
  name: rogue-cron
spec:
  schedule: "*/5 * * * *"
  jobTemplate:
    spec:
      template:
        spec:
          restartPolicy: Never
          containers:
          - name: rogue
            image: ` + appImg + `
`
		if _, err := Validate(Options{RenderedManifests: writeTmp("with-cronjob.yaml", withCronJob), Env: baseReleaseEnv(appImg)}); err == nil {
			t.Fatalf("unexpected CronJob in application manifests must be rejected")
		}

		migWithPod := cleanMigRaw + `
---
apiVersion: v1
kind: Pod
metadata:
  name: rogue-mig-pod
spec:
  containers:
  - name: rogue
    image: ` + appImg + `
`
		if _, err := Validate(Options{MigrateManifests: writeTmp("mig-pod.yaml", migWithPod), Env: baseReleaseEnv(appImg)}); err == nil {
			t.Fatalf("unexpected Pod in migration manifests must be rejected")
		}
	})

	t.Run("f06c_ingress_default_backend_exposing_diagnostics_rejected", func(t *testing.T) {
		defaultBackendIngress := cleanAppRaw + `
---
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: default-backend-diag
spec:
  defaultBackend:
    service:
      name: eventworks-diagnostics
      port:
        number: 9090
`
		if _, err := Validate(Options{RenderedManifests: writeTmp("default-backend-ing.yaml", defaultBackendIngress), Env: baseReleaseEnv(appImg)}); err == nil {
			t.Fatalf("Ingress spec.defaultBackend exposing eventworks-diagnostics must be rejected")
		}
	})

	t.Run("f06c_envfrom_and_secret_volume_credential_isolation_and_command_checks", func(t *testing.T) {
		// Runtime container leaking migrator secret via envFrom.secretRef.
		leakEnvFrom := strings.Replace(cleanAppRaw, "        imagePullPolicy: IfNotPresent\n",
			"        imagePullPolicy: IfNotPresent\n        envFrom:\n        - secretRef:\n            name: eventworks-migrator-secrets\n", 1)
		if leakEnvFrom == cleanAppRaw {
			t.Fatalf("failed to inject envFrom into Deployment fixture")
		}
		if _, err := Validate(Options{RenderedManifests: writeTmp("leak-envfrom.yaml", leakEnvFrom), Env: baseReleaseEnv(appImg)}); err == nil {
			t.Fatalf("runtime envFrom referencing eventworks-migrator-secrets must be rejected")
		}

		// Runtime podSpec leaking migrator secret via mounted Secret volume.
		leakSecVol := strings.Replace(cleanAppRaw, "      volumes:\n",
			"      volumes:\n      - name: rogue-mig\n        secret:\n          secretName: eventworks-migrator-secrets\n", 1)
		if leakSecVol == cleanAppRaw {
			t.Fatalf("failed to inject migrator secret volume into Deployment fixture")
		}
		if _, err := Validate(Options{RenderedManifests: writeTmp("leak-secvol.yaml", leakSecVol), Env: baseReleaseEnv(appImg)}); err == nil {
			t.Fatalf("runtime podSpec mounting eventworks-migrator-secrets must be rejected")
		}

		// Migration Job invoking shell instead of migrate.
		badMigCmd := strings.Replace(cleanMigRaw, "- migrate", "- /bin/sh", 1)
		if badMigCmd == cleanMigRaw {
			t.Fatalf("failed to mutate migrate Job args fixture")
		}
		if _, err := Validate(Options{MigrateManifests: writeTmp("bad-mig-cmd.yaml", badMigCmd), Env: baseReleaseEnv(appImg)}); err == nil {
			t.Fatalf("migration Job invoking non-migrate command must be rejected")
		}
	})

	t.Run("f06c_duplicate_and_ambiguous_yaml_syntax_rejected", func(t *testing.T) {
		dupKeyYAML := `apiVersion: v1
kind: Service
metadata:
  name: dup-test
  name: dup-test-2
`
		if _, err := parseYAMLDocuments(dupKeyYAML); err == nil {
			t.Fatalf("duplicate mapping key in YAML must be rejected")
		}

		dupSeqItemYAML := `apiVersion: v1
kind: Deployment
spec:
  containers:
  - name: c1
    name: c2
`
		if _, err := parseYAMLDocuments(dupSeqItemYAML); err == nil {
			t.Fatalf("duplicate mapping key in sequence item must be rejected")
		}

		anchorYAML := `apiVersion: v1
kind: ConfigMap
metadata:
  name: &a foo
`
		if _, err := parseYAMLDocuments(anchorYAML); err == nil {
			t.Fatalf("YAML anchor syntax must be rejected")
		}

		mergeKeyYAML := `apiVersion: v1
kind: ConfigMap
<<: *base
`
		if _, err := parseYAMLDocuments(mergeKeyYAML); err == nil {
			t.Fatalf("YAML merge key must be rejected")
		}

		tabIndentYAML := "apiVersion: v1\nmetadata:\n\tname: bad-tab\n"
		if _, err := parseYAMLDocuments(tabIndentYAML); err == nil {
			t.Fatalf("YAML tab indentation must be rejected")
		}

		foldedScalarYAML := "apiVersion: v1\ndata:\n  cfg: >\n    hello\n"
		if _, err := parseYAMLDocuments(foldedScalarYAML); err == nil {
			t.Fatalf("unsupported folded YAML scalar must be rejected")
		}

		flowMapYAML := "apiVersion: v1\nmetadata: {name: flow}\n"
		if _, err := parseYAMLDocuments(flowMapYAML); err == nil {
			t.Fatalf("unsupported non-empty YAML flow mapping must be rejected")
		}
	})

	// --- Positive effective mode & migration-only scope passes ---

	t.Run("effective_mode_passes_with_bound_config_across_compose_and_k8s", func(t *testing.T) {
		msg, err := Validate(Options{
			OfflineConformance:  false,
			ConfigFile:          caCfg,
			ComposeFiles:        []string{filepath.Join(root, "compose.release.yaml"), filepath.Join(root, "compose.business.yaml"), filepath.Join(root, "compose.ca.runtime.yaml")},
			ComposeMigrateFiles: []string{filepath.Join(root, "compose.migrate.yaml"), filepath.Join(root, "compose.ca.migrate.yaml")},
			RenderedManifests:   caApp,
			MigrateManifests:    cleanMig,
			Env:                 effectiveComposeEnv(caCfg),
		})
		if err != nil {
			t.Fatalf("expected full bound effective release preflight PASS, got: %v", err)
		}
		if !strings.Contains(msg, "EFFECTIVE_RELEASE_PREFLIGHT") ||
			!strings.Contains(msg, "scope=[compose_runtime,compose_migrate,k8s_app,k8s_migrate]") ||
			!strings.Contains(msg, "compose_runtime=sha256:") ||
			!strings.Contains(msg, "k8s_app=sha256:") {
			t.Fatalf("expected explicit mode, full scope, and safe config digests in PASS output, got: %s", msg)
		}
		if strings.Contains(msg, "SUPER_SECRET_DSN_999") || strings.Contains(msg, "SUPER_SECRET_KAFKA_999") {
			t.Fatalf("PASS output leaked secret material: %s", msg)
		}
	})

	t.Run("migration_only_effective_scope_passes_independently", func(t *testing.T) {
		msg, err := Validate(Options{
			OfflineConformance: false,
			MigrateManifests:   cleanMig,
			Env:                baseReleaseEnv(appImg),
		})
		if err != nil {
			t.Fatalf("expected migration-only effective scope to PASS, got: %v", err)
		}
		if !strings.Contains(msg, "scope=[k8s_migrate]") {
			t.Fatalf("expected scope=[k8s_migrate], got: %s", msg)
		}
	})
}

// TestF06DEntrypointSingleContainerAndMountOverlapRejection verifies all three
// carried-forward F06-D corrections:
//  1. Effective Compose entrypoint validated independently of command.
//  2. Approved single-container topology enforced; unapproved initContainers rejected.
//  3. Ambiguous or overlapping mounts shadowing config/schema/CA/TLS paths rejected.
func TestF06DEntrypointSingleContainerAndMountOverlapRejection(t *testing.T) {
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
	cleanCfg := writeTmp("clean-cfg.json", extractK8sConfigJSON(t, cleanAppRaw))

	env := baseReleaseEnv(appImg)
	env["EVENTWORKS_CONFIG_HOST_PATH"] = cleanCfg
	env["EVENTWORKS_DATABASE_DSN"] = "postgres://ew_runtime:pw@db.internal:5432/eventworks?sslmode=verify-full"
	env["EVENTWORKS_MIGRATOR_DSN"] = "postgres://ew_migrator:pw@db.internal:5432/eventworks?sslmode=verify-full"
	env["EVENTWORKS_KAFKA_SASL_USERNAME"] = "ew-user"
	env["EVENTWORKS_KAFKA_SASL_PASSWORD"] = "ew-pass"
	env["EVENTWORKS_CURSOR_HMAC_SECRET"] = "0123456789abcdef0123456789abcdef"

	t.Run("compose_runtime_shell_entrypoint_override_rejected", func(t *testing.T) {
		override := writeTmp("shell-ep.yaml", "services:\n  eventworks:\n    entrypoint: [\"/bin/sh\", \"-c\", \"id\"]\n")
		if _, err := Validate(Options{
			ComposeFiles: []string{filepath.Join(root, "compose.release.yaml"), override},
			Env:          env,
		}); err == nil {
			t.Fatalf("expected runtime Compose shell entrypoint override to be rejected")
		}
	})

	t.Run("compose_runtime_migrate_entrypoint_rejected", func(t *testing.T) {
		override := writeTmp("migrate-ep.yaml", "services:\n  eventworks:\n    entrypoint: [\"/eventworks\", \"migrate\"]\n")
		if _, err := Validate(Options{
			ComposeFiles: []string{filepath.Join(root, "compose.release.yaml"), override},
			Env:          env,
		}); err == nil {
			t.Fatalf("expected runtime Compose migrate entrypoint override to be rejected")
		}
	})

	t.Run("compose_migrate_shell_entrypoint_with_migrate_command_rejected", func(t *testing.T) {
		override := writeTmp("mig-shell-ep.yaml", "services:\n  eventworks-migrate:\n    entrypoint: [\"/bin/sh\", \"-c\"]\n")
		if _, err := Validate(Options{
			ComposeMigrateFiles: []string{filepath.Join(root, "compose.migrate.yaml"), override},
			Env:                 env,
		}); err == nil {
			t.Fatalf("expected migrate Compose shell entrypoint to be rejected even when command is migrate")
		}
	})

	t.Run("k8s_compliant_second_sidecar_container_rejected", func(t *testing.T) {
		compliantSidecar := strings.Replace(cleanAppRaw, "      volumes:\n", `      - name: compliant-sidecar
        image: `+appImg+`
        securityContext:
          allowPrivilegeEscalation: false
          capabilities:
            drop:
            - ALL
          readOnlyRootFilesystem: true
          runAsGroup: 65532
          runAsNonRoot: true
          runAsUser: 65532
        volumeMounts:
        - mountPath: /etc/eventworks/config
          name: config
          readOnly: true
        - mountPath: /etc/eventworks/schemas
          name: schemas
          readOnly: true
      volumes:
`, 1)
		if compliantSidecar == cleanAppRaw {
			t.Fatalf("failed to inject compliant sidecar")
		}
		if _, err := Validate(Options{RenderedManifests: writeTmp("sidecar.yaml", compliantSidecar), Env: env}); err == nil {
			t.Fatalf("expected even a compliant second sidecar container to be rejected under single-container policy")
		}
	})

	t.Run("k8s_compliant_init_container_rejected_in_deployment_and_migrate_job", func(t *testing.T) {
		initBlock := `      initContainers:
      - name: compliant-init
        image: ` + appImg + `
        securityContext:
          allowPrivilegeEscalation: false
          capabilities:
            drop:
            - ALL
          readOnlyRootFilesystem: true
          runAsGroup: 65532
          runAsNonRoot: true
          runAsUser: 65532
      containers:
`
		appWithInit := strings.Replace(cleanAppRaw, "      containers:\n", initBlock, 1)
		if appWithInit == cleanAppRaw {
			t.Fatalf("failed to inject Deployment initContainer")
		}
		if _, err := Validate(Options{RenderedManifests: writeTmp("app-init.yaml", appWithInit), Env: env}); err == nil {
			t.Fatalf("expected unapproved Deployment initContainer to be rejected")
		}

		migWithInit := strings.Replace(cleanMigRaw, "      containers:\n", initBlock, 1)
		if migWithInit == cleanMigRaw {
			t.Fatalf("failed to inject Job initContainer")
		}
		if _, err := Validate(Options{MigrateManifests: writeTmp("mig-init.yaml", migWithInit), Env: env}); err == nil {
			t.Fatalf("expected unapproved Migration Job initContainer to be rejected")
		}
	})

	t.Run("overlapping_mounts_shadowing_config_or_schemas_rejected_in_compose_and_k8s", func(t *testing.T) {
		// Compose: parent mount /etc/eventworks shadows /etc/eventworks/config.json and /etc/eventworks/schemas.
		shadowDir := t.TempDir()
		shadowCompose := writeTmp("shadow-compose.yaml", "services:\n  eventworks:\n    volumes:\n      - \""+shadowDir+":/etc/eventworks:ro\"\n")
		if _, err := Validate(Options{
			ComposeFiles: []string{filepath.Join(root, "compose.release.yaml"), filepath.Join(root, "compose.business.yaml"), shadowCompose},
			Env:          env,
		}); err == nil {
			t.Fatalf("expected overlapping parent mount /etc/eventworks in Compose to be rejected")
		}

		// Kubernetes: child mount /etc/eventworks/config/config.json shadows ConfigMap mount /etc/eventworks/config.
		shadowK8s := strings.Replace(cleanAppRaw, "        - mountPath: /etc/eventworks/schemas\n",
			"        - mountPath: /etc/eventworks/config/config.json\n          name: schemas\n          readOnly: true\n        - mountPath: /etc/eventworks/schemas\n", 1)
		if shadowK8s == cleanAppRaw {
			t.Fatalf("failed to inject overlapping K8s volumeMount")
		}
		if _, err := Validate(Options{RenderedManifests: writeTmp("shadow-k8s.yaml", shadowK8s), Env: env}); err == nil {
			t.Fatalf("expected overlapping K8s mount shadowing /etc/eventworks/config to be rejected")
		}
	})
}
