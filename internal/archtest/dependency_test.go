// Package archtest verifies ADR-009 modular hexagonal dependency constraints
// against direct production imports reported by the Go toolchain.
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

func hasPrefixOrEqual(path, prefix string) bool {
	return path == prefix || strings.HasPrefix(path, prefix+"/")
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
			imported, impInternal := relPkg(imp)

			switch {
			case hasPrefixOrEqual(importer, "internal/domain"):
				// Q-ARCH-01: Domain imports only stdlib and internal/domain descendants.
				if !impInternal {
					if !isStdlib(imp) {
						violations = append(violations, violation{
							Importer: importer,
							Imported: imp,
							Rule:     "Q-ARCH-01: domain must not import third-party packages",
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
				// Q-ARCH-02: Application imports domain and own allowed subpackages only.
				if !impInternal {
					continue
				}
				if hasPrefixOrEqual(imported, "internal/domain") {
					continue
				}
				if hasPrefixOrEqual(imported, "internal/application") {
					// Base application must not import execution or publication.
					if importer == "internal/application" &&
						(hasPrefixOrEqual(imported, "internal/application/execution") ||
							hasPrefixOrEqual(imported, "internal/application/publication")) {
						violations = append(violations, violation{
							Importer: importer,
							Imported: imported,
							Rule:     "Q-ARCH-02: application base must not import execution or publication",
						})
					}
					// Execution and publication must not import each other.
					if hasPrefixOrEqual(importer, "internal/application/execution") &&
						hasPrefixOrEqual(imported, "internal/application/publication") {
						violations = append(violations, violation{
							Importer: importer,
							Imported: imported,
							Rule:     "Q-ARCH-02: execution must not import publication",
						})
					}
					if hasPrefixOrEqual(importer, "internal/application/publication") &&
						hasPrefixOrEqual(imported, "internal/application/execution") {
						violations = append(violations, violation{
							Importer: importer,
							Imported: imported,
							Rule:     "Q-ARCH-02: publication must not import execution",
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
				// Q-ARCH-04: Independent processors import domain, base application port, and own private subpackages only.
				if !impInternal {
					continue
				}
				if hasPrefixOrEqual(imported, "internal/domain") {
					continue
				}
				if imported == "internal/application" {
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
				if hasPrefixOrEqual(imported, "internal/domain") || imported == "internal/application" {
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
		modulePath + "/internal/processor/passthrough",
		modulePath + "/internal/processor/transform",
		modulePath + "/internal/adapter/inbound/httpapi",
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
	// Positive fixture: all legal edges + test imports ignored + transitive imports not misclassified.
	positive := []pkgInfo{
		{
			ImportPath:   modulePath + "/internal/domain",
			Imports:      []string{"errors", "fmt"},
			XTestImports: []string{modulePath + "/internal/bootstrap"}, // test imports must not trigger production policy
		},
		{
			ImportPath: modulePath + "/internal/application",
			Imports:    []string{"context", modulePath + "/internal/domain"},
		},
		{
			ImportPath: modulePath + "/internal/processor/passthrough",
			Imports:    []string{"context", modulePath + "/internal/domain", modulePath + "/internal/application", modulePath + "/internal/processor/passthrough/internal/sub"},
		},
		{
			ImportPath: modulePath + "/internal/processor/transform",
			Imports:    []string{"context", modulePath + "/internal/domain", modulePath + "/internal/application"},
		},
		{
			ImportPath: modulePath + "/internal/adapter/inbound/httpapi",
			Imports:    []string{"net/http", modulePath + "/internal/domain", modulePath + "/internal/application"},
		},
		{
			ImportPath: modulePath + "/internal/bootstrap",
			Imports: []string{
				modulePath + "/internal/config",
				modulePath + "/internal/application",
				modulePath + "/internal/processor/passthrough",
				modulePath + "/internal/processor/transform",
				modulePath + "/internal/adapter/inbound/httpapi",
			},
		},
		{
			ImportPath: modulePath + "/cmd/eventworks",
			Imports:    []string{modulePath + "/internal/bootstrap", modulePath + "/internal/config"},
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
			name: "execution_imports_publication",
			pkg:  pkgInfo{ImportPath: modulePath + "/internal/application/execution", Imports: []string{modulePath + "/internal/application/publication"}},
		},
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
