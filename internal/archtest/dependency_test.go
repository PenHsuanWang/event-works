// Package archtest verifies ADR-009 modular hexagonal dependency constraints
// against direct production imports reported by the Go toolchain (`go list -json`).
//
// Limits of import-based enforcement:
//   - Checks direct production Imports (respecting Go build constraints) and
//     intentionally excludes transitive Deps and TestImports/XTestImports.
//   - Prevents prohibited package dependencies (e.g. domain -> net/http,
//     database/sql, os, log/slog; application/processor -> external SDKs;
//     processor -> sibling processor), but cannot inspect individual call sites
//     within an allowed package (such as time.Now() vs explicit time.Time values)
//     or qualify runtime integration behavior.
//   - Q-ARCH-03 and future PostgreSQL/Kafka adapter wiring remain deferred until
//     those adapters are implemented in PR03-PR05.
package archtest_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

const modulePath = "github.com/PenHsuanWang/event-works"

type pkgInfo struct {
	ImportPath   string   `json:"ImportPath"`
	Imports      []string `json:"Imports"`
	TestImports  []string `json:"TestImports"`
	XTestImports []string `json:"XTestImports"`
}

type violation struct {
	Importer string
	Imported string
	Rule     string
}

func (v violation) String() string {
	return fmt.Sprintf("%s -> %s (%s)", v.Importer, v.Imported, v.Rule)
}

func loadRepoPackages(t *testing.T) []pkgInfo {
	t.Helper()
	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	cmd := exec.Command("go", "list", "-json", "./...")
	cmd.Dir = repoRoot
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list -json ./... failed: %v", err)
	}

	var pkgs []pkgInfo
	dec := json.NewDecoder(bytes.NewReader(out))
	for {
		var p pkgInfo
		if err := dec.Decode(&p); err != nil {
			if err == io.EOF {
				break
			}
			t.Fatalf("decode go list output: %v", err)
		}
		pkgs = append(pkgs, p)
	}
	if len(pkgs) == 0 {
		t.Fatal("go list returned zero packages")
	}
	return pkgs
}

func relPkg(importPath string) (string, bool) {
	if importPath == modulePath {
		return "", true
	}
	prefix := modulePath + "/"
	if strings.HasPrefix(importPath, prefix) {
		return strings.TrimPrefix(importPath, prefix), true
	}
	return "", false
}

func isStdlib(importPath string) bool {
	if importPath == "" {
		return false
	}
	first, _, _ := strings.Cut(importPath, "/")
	return !strings.Contains(first, ".")
}

// isForbiddenInfraStdlib reports whether a Go standard-library package represents
// infrastructure, external I/O, environment, telemetry, or dynamic-plugin access
// forbidden in pure domain, application core, or side-effect-free processors.
func isForbiddenInfraStdlib(importPath string) bool {
	forbiddenExactOrPrefix := []string{
		"database",
		"net",
		"os",
		"io/fs",
		"path/filepath",
		"syscall",
		"plugin",
		"log",
		"flag",
		"expvar",
		"runtime/pprof",
		"runtime/trace",
		"embed",
	}
	for _, prefix := range forbiddenExactOrPrefix {
		if hasPrefixOrEqual(importPath, prefix) {
			return true
		}
	}
	return false
}

func hasPrefixOrEqual(path, prefix string) bool {
	return path == prefix || strings.HasPrefix(path, prefix+"/")
}

func isApplicationBase(path string) bool {
	return hasPrefixOrEqual(path, "internal/application") &&
		!hasPrefixOrEqual(path, "internal/application/execution") &&
		!hasPrefixOrEqual(path, "internal/application/publication") &&
		!hasPrefixOrEqual(path, "internal/application/operations")
}

func familyChild(path, root string) (string, bool) {
	prefix := root + "/"
	if !strings.HasPrefix(path, prefix) {
		return "", false
	}
	rest := strings.TrimPrefix(path, prefix)
	child, _, _ := strings.Cut(rest, "/")
	if child == "" {
		return "", false
	}
	return child, true
}

// checkDependencyPolicy enforces the direct production import matrix from
// docs/architecture/component-design.md (ADR-009). It inspects pkg.Imports only
// (never transitive Deps or TestImports/XTestImports).
func checkDependencyPolicy(pkgs []pkgInfo) []violation {
	var violations []violation

	for _, pkg := range pkgs {
		importer, internal := relPkg(pkg.ImportPath)
		if !internal {
			continue
		}
		// Test-only conformance package and documentation tooling are outside runtime layers.
		if hasPrefixOrEqual(importer, "internal/archtest") || hasPrefixOrEqual(importer, "tools") {
			continue
		}

		for _, imp := range pkg.Imports {
			// F07 + PR04: Enforce concrete third-party library ownership across ALL internal production packages.
			if hasPrefixOrEqual(imp, "github.com/golang-jwt/jwt/v5") &&
				!hasPrefixOrEqual(importer, "internal/adapter/inbound/authjwt") {
				violations = append(violations, violation{
					Importer: importer,
					Imported: imp,
					Rule:     "Q-ARCH-03: github.com/golang-jwt/jwt/v5 may be imported only by internal/adapter/inbound/authjwt",
				})
				continue
			}
			if hasPrefixOrEqual(imp, "github.com/santhosh-tekuri/jsonschema/v6") &&
				!hasPrefixOrEqual(importer, "internal/adapter/outbound/schema") {
				violations = append(violations, violation{
					Importer: importer,
					Imported: imp,
					Rule:     "Q-ARCH-03: github.com/santhosh-tekuri/jsonschema/v6 may be imported only by internal/adapter/outbound/schema",
				})
				continue
			}
			if hasPrefixOrEqual(imp, "github.com/jackc/pgx/v5") &&
				!hasPrefixOrEqual(importer, "internal/adapter/outbound/postgres") {
				violations = append(violations, violation{
					Importer: importer,
					Imported: imp,
					Rule:     "Q-ARCH-03: github.com/jackc/pgx/v5 may be imported only by internal/adapter/outbound/postgres",
				})
				continue
			}
			if hasPrefixOrEqual(imp, "github.com/twmb/franz-go") &&
				!hasPrefixOrEqual(importer, "internal/adapter/outbound/kafka") {
				violations = append(violations, violation{
					Importer: importer,
					Imported: imp,
					Rule:     "Q-ARCH-03: github.com/twmb/franz-go may be imported only by internal/adapter/outbound/kafka",
				})
				continue
			}
			if hasPrefixOrEqual(imp, "github.com/prometheus/client_golang") &&
				!hasPrefixOrEqual(importer, "internal/adapter/outbound/telemetry") {
				violations = append(violations, violation{
					Importer: importer,
					Imported: imp,
					Rule:     "Q-ARCH-03: github.com/prometheus/client_golang may be imported only by internal/adapter/outbound/telemetry",
				})
				continue
			}
			if hasPrefixOrEqual(imp, "go.opentelemetry.io/otel") &&
				!hasPrefixOrEqual(importer, "internal/adapter/outbound/telemetry") {
				violations = append(violations, violation{
					Importer: importer,
					Imported: imp,
					Rule:     "Q-ARCH-03: go.opentelemetry.io/otel may be imported only by internal/adapter/outbound/telemetry",
				})
				continue
			}

			imported, impInternal := relPkg(imp)

			switch {
			case hasPrefixOrEqual(importer, "internal/domain"):
				// Q-ARCH-01: Domain imports only pure stdlib and internal/domain descendants.
				if !impInternal {
					if !isStdlib(imp) {
						violations = append(violations, violation{
							Importer: importer,
							Imported: imp,
							Rule:     "Q-ARCH-01: domain must not import third-party packages",
						})
					} else if isForbiddenInfraStdlib(imp) {
						violations = append(violations, violation{
							Importer: importer,
							Imported: imp,
							Rule:     "Q-ARCH-01: domain must not import infrastructure, I/O, or telemetry stdlib packages",
						})
					}
					continue
				}
				if !hasPrefixOrEqual(imported, "internal/domain") {
					violations = append(violations, violation{
						Importer: importer,
						Imported: imported,
						Rule:     "Q-ARCH-01: domain must not import non-domain internal packages",
					})
				}

			case hasPrefixOrEqual(importer, "internal/application"):
				// Q-ARCH-02: Application imports pure stdlib, domain, and own allowed subpackages only.
				if !impInternal {
					if !isStdlib(imp) {
						violations = append(violations, violation{
							Importer: importer,
							Imported: imp,
							Rule:     "Q-ARCH-02: application must not import external infrastructure SDKs",
						})
					} else if isForbiddenInfraStdlib(imp) {
						violations = append(violations, violation{
							Importer: importer,
							Imported: imp,
							Rule:     "Q-ARCH-02: application must not import infrastructure, I/O, or concrete telemetry stdlib packages",
						})
					}
					continue
				}
				if hasPrefixOrEqual(imported, "internal/domain") {
					continue
				}
				if hasPrefixOrEqual(imported, "internal/application") {
					// Application base and its non-execution/publication/operations descendants must not import those subpackages.
					if isApplicationBase(importer) &&
						(hasPrefixOrEqual(imported, "internal/application/execution") ||
							hasPrefixOrEqual(imported, "internal/application/publication") ||
							hasPrefixOrEqual(imported, "internal/application/operations")) {
						violations = append(violations, violation{
							Importer: importer,
							Imported: imported,
							Rule:     "Q-ARCH-02: application base packages must not import execution, publication, or operations",
						})
					}
					// Execution, publication, and operations must not cross-import each other.
					if (hasPrefixOrEqual(importer, "internal/application/execution") &&
						(hasPrefixOrEqual(imported, "internal/application/publication") || hasPrefixOrEqual(imported, "internal/application/operations"))) ||
						(hasPrefixOrEqual(importer, "internal/application/publication") &&
							(hasPrefixOrEqual(imported, "internal/application/execution") || hasPrefixOrEqual(imported, "internal/application/operations"))) ||
						(hasPrefixOrEqual(importer, "internal/application/operations") &&
							(hasPrefixOrEqual(imported, "internal/application/execution") || hasPrefixOrEqual(imported, "internal/application/publication"))) {
						violations = append(violations, violation{
							Importer: importer,
							Imported: imported,
							Rule:     "Q-ARCH-02: execution, publication, and operations must not cross-import each other",
						})
					}
					continue
				}
				violations = append(violations, violation{
					Importer: importer,
					Imported: imported,
					Rule:     "Q-ARCH-02: application must not import processors, adapters, config, observability, or bootstrap",
				})

			case hasPrefixOrEqual(importer, "internal/processor"):
				// Q-ARCH-04: Independent processors import pure stdlib, domain, application base ports, and own private subpackages only.
				if !impInternal {
					if !isStdlib(imp) {
						violations = append(violations, violation{
							Importer: importer,
							Imported: imp,
							Rule:     "Q-ARCH-04: processor must not import external infrastructure SDKs",
						})
					} else if isForbiddenInfraStdlib(imp) {
						violations = append(violations, violation{
							Importer: importer,
							Imported: imp,
							Rule:     "Q-ARCH-04: processor must not import infrastructure, I/O, or telemetry stdlib packages",
						})
					}
					continue
				}
				if hasPrefixOrEqual(imported, "internal/domain") {
					continue
				}
				if isApplicationBase(imported) {
					continue
				}
				if hasPrefixOrEqual(imported, "internal/processor") {
					impChild, ok1 := familyChild(importer, "internal/processor")
					tgtChild, ok2 := familyChild(imported, "internal/processor")
					if ok1 && ok2 && impChild == tgtChild {
						continue
					}
					violations = append(violations, violation{
						Importer: importer,
						Imported: imported,
						Rule:     "Q-ARCH-04: processor must not import sibling processor implementations",
					})
					continue
				}
				violations = append(violations, violation{
					Importer: importer,
					Imported: imported,
					Rule:     "Q-ARCH-04: processor must not import adapters, bootstrap, config, or non-port application subpackages",
				})

			case hasPrefixOrEqual(importer, "internal/adapter/inbound"):
				if !impInternal {
					continue
				}
				if hasPrefixOrEqual(imported, "internal/domain") || hasPrefixOrEqual(imported, "internal/application") {
					continue
				}
				if hasPrefixOrEqual(imported, "internal/adapter/inbound") {
					impChild, ok1 := familyChild(importer, "internal/adapter/inbound")
					tgtChild, ok2 := familyChild(imported, "internal/adapter/inbound")
					if ok1 && ok2 && impChild == tgtChild {
						continue
					}
					violations = append(violations, violation{
						Importer: importer,
						Imported: imported,
						Rule:     "Q-ARCH-03: inbound adapter must not import sibling inbound adapters",
					})
					continue
				}
				violations = append(violations, violation{
					Importer: importer,
					Imported: imported,
					Rule:     "Q-ARCH-03: inbound adapter must not import processors, outbound adapters, or bootstrap",
				})

			case hasPrefixOrEqual(importer, "internal/adapter/outbound"):
				if !impInternal {
					continue
				}
				if hasPrefixOrEqual(imported, "internal/domain") || isApplicationBase(imported) {
					continue
				}
				if hasPrefixOrEqual(imported, "internal/adapter/outbound") {
					impChild, ok1 := familyChild(importer, "internal/adapter/outbound")
					tgtChild, ok2 := familyChild(imported, "internal/adapter/outbound")
					if ok1 && ok2 && impChild == tgtChild {
						continue
					}
					violations = append(violations, violation{
						Importer: importer,
						Imported: imported,
						Rule:     "Q-ARCH-03: outbound adapter must not import sibling outbound adapters",
					})
					continue
				}
				violations = append(violations, violation{
					Importer: importer,
					Imported: imported,
					Rule:     "Q-ARCH-03: outbound adapter must not import processors, inbound adapters, or bootstrap",
				})

			case hasPrefixOrEqual(importer, "internal/config"):
				if !impInternal {
					continue
				}
				if !hasPrefixOrEqual(imported, "internal/config") {
					violations = append(violations, violation{
						Importer: importer,
						Imported: imported,
						Rule:     "config must not import business, adapter, or bootstrap packages",
					})
				}

			case hasPrefixOrEqual(importer, "cmd/eventworks"):
				if !impInternal {
					continue
				}
				if !hasPrefixOrEqual(imported, "internal/bootstrap") && !hasPrefixOrEqual(imported, "internal/config") {
					violations = append(violations, violation{
						Importer: importer,
						Imported: imported,
						Rule:     "cmd/eventworks may import only internal/bootstrap and internal/config",
					})
				}

			case hasPrefixOrEqual(importer, "internal/bootstrap"):
				// Bootstrap is the explicit composition root; all internal families allowed.
				continue
			}
		}
	}

	return violations
}

func TestRepositoryArchitectureConformance(t *testing.T) {
	pkgs := loadRepoPackages(t)

	// Confirm expected EW-PR02 packages were actually inspected.
	seen := make(map[string]bool, len(pkgs))
	for _, p := range pkgs {
		seen[p.ImportPath] = true
	}
	required := []string{
		modulePath + "/internal/domain",
		modulePath + "/internal/application",
		modulePath + "/internal/application/execution",
		modulePath + "/internal/application/publication",
		modulePath + "/internal/processor/passthrough",
		modulePath + "/internal/processor/transform",
		modulePath + "/internal/adapter/inbound/httpapi",
		modulePath + "/internal/adapter/inbound/authjwt",
		modulePath + "/internal/adapter/outbound/schema",
		modulePath + "/internal/adapter/outbound/postgres",
		modulePath + "/internal/adapter/outbound/kafka",
		modulePath + "/internal/bootstrap",
		modulePath + "/internal/config",
		modulePath + "/cmd/eventworks",
	}
	for _, req := range required {
		if !seen[req] {
			t.Fatalf("expected package %s not found in go list output", req)
		}
	}

	violations := checkDependencyPolicy(pkgs)
	if len(violations) > 0 {
		var lines []string
		for _, v := range violations {
			lines = append(lines, v.String())
		}
		t.Fatalf("architecture dependency policy violations:\n%s", strings.Join(lines, "\n"))
	}
}

func TestDependencyPolicyPositiveAndNegativeFixtures(t *testing.T) {
	// Positive fixture: all legal edges + pure stdlib + private subpackages + test imports ignored.
	positive := []pkgInfo{
		{
			ImportPath:   modulePath + "/internal/domain",
			Imports:      []string{"errors", "fmt", "slices", "unicode/utf8"},
			TestImports:  []string{"testing"},
			XTestImports: []string{modulePath + "/internal/bootstrap", "net/http"},
		},
		{
			ImportPath: modulePath + "/internal/application",
			Imports:    []string{"bytes", "cmp", "context", "encoding/json", "errors", "fmt", "io", "maps", "reflect", "slices", "unicode/utf8", modulePath + "/internal/domain"},
		},
		{
			ImportPath: modulePath + "/internal/application/ports",
			Imports:    []string{"context", modulePath + "/internal/domain"},
		},
		{
			ImportPath: modulePath + "/internal/processor/passthrough",
			Imports:    []string{"context", modulePath + "/internal/domain", modulePath + "/internal/application", modulePath + "/internal/processor/passthrough/internal/sub"},
		},
		{
			ImportPath: modulePath + "/internal/processor/transform",
			Imports:    []string{"bytes", "context", "encoding/json", "fmt", "slices", modulePath + "/internal/domain", modulePath + "/internal/application"},
		},
		{
			ImportPath: modulePath + "/internal/adapter/inbound/httpapi",
			Imports:    []string{"net/http", modulePath + "/internal/domain", modulePath + "/internal/application"},
		},
		{
			ImportPath: modulePath + "/internal/adapter/inbound/authjwt",
			Imports:    []string{"crypto/rsa", "github.com/golang-jwt/jwt/v5", modulePath + "/internal/application"},
		},
		{
			ImportPath: modulePath + "/internal/adapter/outbound/schema",
			Imports:    []string{"encoding/json", "github.com/santhosh-tekuri/jsonschema/v6", modulePath + "/internal/application"},
		},
		{
			ImportPath: modulePath + "/internal/adapter/outbound/postgres",
			Imports:    []string{"context", "github.com/jackc/pgx/v5", "github.com/jackc/pgx/v5/pgxpool", modulePath + "/internal/domain", modulePath + "/internal/application"},
		},
		{
			ImportPath: modulePath + "/internal/adapter/outbound/kafka",
			Imports:    []string{"context", "crypto/tls", "github.com/twmb/franz-go/pkg/kgo", "github.com/twmb/franz-go/pkg/kerr", modulePath + "/internal/application"},
		},
		{
			ImportPath: modulePath + "/internal/application/execution",
			Imports:    []string{"context", "crypto/rand", "encoding/hex", "encoding/json", "errors", "fmt", "sync", "time", modulePath + "/internal/domain", modulePath + "/internal/application"},
		},
		{
			ImportPath: modulePath + "/internal/application/publication",
			Imports:    []string{"context", "crypto/rand", "encoding/binary", "errors", "fmt", "math", "sync", "sync/atomic", "time", modulePath + "/internal/domain", modulePath + "/internal/application"},
		},
		{
			ImportPath:   modulePath + "/internal/bootstrap",
			XTestImports: []string{"github.com/golang-jwt/jwt/v5"},
			Imports: []string{
				"log/slog",
				"net/http",
				modulePath + "/internal/config",
				modulePath + "/internal/application",
				modulePath + "/internal/processor/passthrough",
				modulePath + "/internal/processor/transform",
				modulePath + "/internal/adapter/inbound/httpapi",
				modulePath + "/internal/adapter/inbound/authjwt",
				modulePath + "/internal/adapter/outbound/schema",
			},
		},
		{
			ImportPath: modulePath + "/cmd/eventworks",
			Imports:    []string{"os", "log/slog", modulePath + "/internal/bootstrap", modulePath + "/internal/config"},
		},
	}
	if got := checkDependencyPolicy(positive); len(got) != 0 {
		t.Fatalf("positive fixture unexpectedly failed: %v", got)
	}

	// Negative fixtures: every forbidden direct production edge must be rejected.
	negativeCases := []struct {
		name string
		pkg  pkgInfo
	}{
		// F03 Domain infrastructure/IO/telemetry stdlib & internal/third-party restrictions (Q-ARCH-01).
		{
			name: "domain_imports_net_http",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/domain", Imports: []string{"net/http"}},
		},
		{
			name: "domain_imports_database_sql",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/domain", Imports: []string{"database/sql"}},
		},
		{
			name: "domain_imports_os",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/domain", Imports: []string{"os"}},
		},
		{
			name: "domain_imports_os_exec",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/domain", Imports: []string{"os/exec"}},
		},
		{
			name: "domain_imports_log_slog",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/domain", Imports: []string{"log/slog"}},
		},
		{
			name: "domain_imports_runtime_trace",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/domain", Imports: []string{"runtime/trace"}},
		},
		{
			name: "domain_imports_plugin",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/domain", Imports: []string{"plugin"}},
		},
		{
			name: "domain_imports_application",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/domain", Imports: []string{modulePath + "/internal/application"}},
		},
		{
			name: "domain_imports_adapter",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/domain", Imports: []string{modulePath + "/internal/adapter/inbound/httpapi"}},
		},
		{
			name: "domain_imports_processor",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/domain", Imports: []string{modulePath + "/internal/processor/transform"}},
		},
		{
			name: "domain_imports_config",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/domain", Imports: []string{modulePath + "/internal/config"}},
		},
		{
			name: "domain_imports_bootstrap",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/domain", Imports: []string{modulePath + "/internal/bootstrap"}},
		},
		{
			name: "domain_imports_third_party",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/domain", Imports: []string{"github.com/example/sdk"}},
		},

		// F03 Application isolation, base descendants, and SDK ownership (Q-ARCH-02).
		{
			name: "application_imports_processor",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/application", Imports: []string{modulePath + "/internal/processor/passthrough"}},
		},
		{
			name: "application_imports_adapter",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/application", Imports: []string{modulePath + "/internal/adapter/inbound/httpapi"}},
		},
		{
			name: "application_imports_bootstrap",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/application", Imports: []string{modulePath + "/internal/bootstrap"}},
		},
		{
			name: "application_base_imports_execution",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/application", Imports: []string{modulePath + "/internal/application/execution"}},
		},
		{
			name: "application_base_descendant_imports_execution",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/application/ports", Imports: []string{modulePath + "/internal/application/execution"}},
		},
		{
			name: "application_base_descendant_imports_publication",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/application/contracts", Imports: []string{modulePath + "/internal/application/publication"}},
		},
		{
			name: "execution_imports_publication",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/application/execution", Imports: []string{modulePath + "/internal/application/publication"}},
		},
		{
			name: "application_imports_external_pgx_sdk",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/application", Imports: []string{"github.com/jackc/pgx/v5"}},
		},
		{
			name: "application_imports_external_kafka_sdk",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/application", Imports: []string{"github.com/twmb/franz-go/pkg/kgo"}},
		},
		{
			name: "application_imports_database_sql",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/application", Imports: []string{"database/sql"}},
		},
		{
			name: "application_imports_net_http",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/application", Imports: []string{"net/http"}},
		},

		// F03 Processor isolation and SDK/IO restrictions (Q-ARCH-04).
		{
			name: "processor_imports_sibling_processor",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/processor/transform", Imports: []string{modulePath + "/internal/processor/passthrough"}},
		},
		{
			name: "processor_imports_adapter",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/processor/passthrough", Imports: []string{modulePath + "/internal/adapter/inbound/httpapi"}},
		},
		{
			name: "processor_imports_bootstrap",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/processor/passthrough", Imports: []string{modulePath + "/internal/bootstrap"}},
		},
		{
			name: "processor_imports_external_kafka_sdk",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/processor/transform", Imports: []string{"github.com/twmb/franz-go/pkg/kgo"}},
		},
		{
			name: "processor_imports_net_http",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/processor/transform", Imports: []string{"net/http"}},
		},
		{
			name: "processor_imports_database_sql",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/processor/passthrough", Imports: []string{"database/sql"}},
		},
		{
			name: "processor_imports_os",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/processor/passthrough", Imports: []string{"os"}},
		},
		{
			name: "processor_imports_execution_subpackage",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/processor/transform", Imports: []string{modulePath + "/internal/application/execution"}},
		},

		// Adapter, config, and entry restrictions (Q-ARCH-03).
		{
			name: "inbound_httpapi_imports_sibling_authjwt",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/adapter/inbound/httpapi", Imports: []string{modulePath + "/internal/adapter/inbound/authjwt"}},
		},
		{
			name: "inbound_authjwt_imports_sibling_httpapi",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/adapter/inbound/authjwt", Imports: []string{modulePath + "/internal/adapter/inbound/httpapi"}},
		},
		{
			name: "inbound_httpapi_imports_outbound_schema",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/adapter/inbound/httpapi", Imports: []string{modulePath + "/internal/adapter/outbound/schema"}},
		},
		{
			name: "outbound_schema_imports_inbound_httpapi",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/adapter/outbound/schema", Imports: []string{modulePath + "/internal/adapter/inbound/httpapi"}},
		},
		{
			name: "application_imports_jwt_library",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/application", Imports: []string{"github.com/golang-jwt/jwt/v5"}},
		},
		{
			name: "application_imports_jsonschema_library",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/application", Imports: []string{"github.com/santhosh-tekuri/jsonschema/v6"}},
		},
		// F07: Concrete library ownership negative fixtures across non-owning adapters/bootstrap/config/cmd.
		{
			name: "httpapi_imports_jwt_library",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/adapter/inbound/httpapi", Imports: []string{"github.com/golang-jwt/jwt/v5"}},
		},
		{
			name: "httpapi_imports_jsonschema_library",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/adapter/inbound/httpapi", Imports: []string{"github.com/santhosh-tekuri/jsonschema/v6"}},
		},
		{
			name: "schema_adapter_imports_jwt_library",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/adapter/outbound/schema", Imports: []string{"github.com/golang-jwt/jwt/v5"}},
		},
		{
			name: "authjwt_adapter_imports_jsonschema_library",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/adapter/inbound/authjwt", Imports: []string{"github.com/santhosh-tekuri/jsonschema/v6"}},
		},
		{
			name: "bootstrap_prod_imports_jwt_library",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/bootstrap", Imports: []string{"github.com/golang-jwt/jwt/v5"}},
		},
		{
			name: "bootstrap_prod_imports_jsonschema_library",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/bootstrap", Imports: []string{"github.com/santhosh-tekuri/jsonschema/v6"}},
		},
		{
			name: "postgres_adapter_imports_jwt_library",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/adapter/outbound/postgres", Imports: []string{"github.com/golang-jwt/jwt/v5"}},
		},
		{
			name: "httpapi_imports_pgx_library",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/adapter/inbound/httpapi", Imports: []string{"github.com/jackc/pgx/v5/pgxpool"}},
		},
		{
			name: "execution_imports_pgx_library",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/application/execution", Imports: []string{"github.com/jackc/pgx/v5"}},
		},
		{
			name: "execution_imports_postgres_adapter",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/application/execution", Imports: []string{modulePath + "/internal/adapter/outbound/postgres"}},
		},
		{
			name: "bootstrap_prod_imports_pgx_library",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/bootstrap", Imports: []string{"github.com/jackc/pgx/v5/pgxpool"}},
		},
		{
			name: "schema_adapter_imports_pgx_library",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/adapter/outbound/schema", Imports: []string{"github.com/jackc/pgx/v5"}},
		},
		{
			name: "processor_imports_pgx_library",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/processor/transform", Imports: []string{"github.com/jackc/pgx/v5"}},
		},
		{
			name: "postgres_adapter_imports_sibling_schema",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/adapter/outbound/postgres", Imports: []string{modulePath + "/internal/adapter/outbound/schema"}},
		},
		{
			name: "postgres_adapter_imports_config",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/adapter/outbound/postgres", Imports: []string{modulePath + "/internal/config"}},
		},
		{
			name: "postgres_adapter_imports_execution",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/adapter/outbound/postgres", Imports: []string{modulePath + "/internal/application/execution"}},
		},
		{
			name: "publication_imports_execution",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/application/publication", Imports: []string{modulePath + "/internal/application/execution"}},
		},
		{
			name: "publication_imports_franz_go",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/application/publication", Imports: []string{"github.com/twmb/franz-go/pkg/kgo"}},
		},
		{
			name: "publication_imports_kafka_adapter",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/application/publication", Imports: []string{modulePath + "/internal/adapter/outbound/kafka"}},
		},
		{
			name: "httpapi_imports_franz_go",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/adapter/inbound/httpapi", Imports: []string{"github.com/twmb/franz-go/pkg/kgo"}},
		},
		{
			name: "bootstrap_prod_imports_franz_go",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/bootstrap", Imports: []string{"github.com/twmb/franz-go/pkg/kgo"}},
		},
		{
			name: "postgres_adapter_imports_franz_go",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/adapter/outbound/postgres", Imports: []string{"github.com/twmb/franz-go/pkg/kgo"}},
		},
		{
			name: "kafka_adapter_imports_postgres_adapter",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/adapter/outbound/kafka", Imports: []string{modulePath + "/internal/adapter/outbound/postgres"}},
		},
		{
			name: "kafka_adapter_imports_config",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/adapter/outbound/kafka", Imports: []string{modulePath + "/internal/config"}},
		},
		{
			name: "kafka_adapter_imports_publication_impl",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/adapter/outbound/kafka", Imports: []string{modulePath + "/internal/application/publication"}},
		},
		{
			name: "config_imports_jwt_library",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/config", Imports: []string{"github.com/golang-jwt/jwt/v5"}},
		},
		{
			name: "inbound_imports_processor",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/adapter/inbound/httpapi", Imports: []string{modulePath + "/internal/processor/transform"}},
		},
		{
			name: "inbound_imports_outbound",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/adapter/inbound/httpapi", Imports: []string{modulePath + "/internal/adapter/outbound/postgres"}},
		},
		{
			name: "outbound_imports_sibling_outbound",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/adapter/outbound/postgres", Imports: []string{modulePath + "/internal/adapter/outbound/kafka"}},
		},
		{
			name: "config_imports_domain",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/config", Imports: []string{modulePath + "/internal/domain"}},
		},
		{
			name: "cmd_imports_processor",
			pkg:  pkgInfo{ImportPath: modulePath + "/cmd/eventworks", Imports: []string{modulePath + "/internal/processor/transform"}},
		},
		{
			name: "domain_imports_prometheus",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/domain", Imports: []string{"github.com/prometheus/client_golang/prometheus"}},
		},
		{
			name: "application_imports_otel",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/application", Imports: []string{"go.opentelemetry.io/otel/trace"}},
		},
		{
			name: "operations_imports_execution",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/application/operations", Imports: []string{modulePath + "/internal/application/execution"}},
		},
		{
			name: "operations_imports_publication",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/application/operations", Imports: []string{modulePath + "/internal/application/publication"}},
		},
		{
			name: "bootstrap_imports_prometheus_directly",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/bootstrap", Imports: []string{"github.com/prometheus/client_golang/prometheus"}},
		},
		{
			name: "httpapi_imports_otel_directly",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/adapter/inbound/httpapi", Imports: []string{"go.opentelemetry.io/otel"}},
		},
		{
			name: "postgres_imports_telemetry_adapter",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/adapter/outbound/postgres", Imports: []string{modulePath + "/internal/adapter/outbound/telemetry"}},
		},
	}

	for _, tc := range negativeCases {
		t.Run(tc.name, func(t *testing.T) {
			got := checkDependencyPolicy([]pkgInfo{tc.pkg})
			if len(got) == 0 {
				t.Fatalf("negative fixture %s was not rejected", tc.name)
			}
		})
	}
}
