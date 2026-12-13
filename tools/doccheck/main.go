// Command doccheck validates the structural integrity of EventWorks knowledge files.
// It never writes files, invokes an AI, or accesses the network.
package main

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

type component struct {
	ID           string   `json:"id"`
	Status       string   `json:"status"`
	Actual       []string `json:"actual_paths"`
	Tests        []string `json:"test_paths"`
	Target       []string `json:"target_paths"`
	Contract     string   `json:"contract"`
	Requirements []string `json:"requirements"`
}
type index struct {
	Version    int         `json:"schema_version"`
	Baseline   string      `json:"source_baseline"`
	Components []component `json:"components"`
}

var linkRE = regexp.MustCompile(`\[[^\]\n]+\]\(([^\s)]+)\)`)
var componentRE = regexp.MustCompile(`^CMP-[A-Z0-9-]+$`)
var requirementRE = regexp.MustCompile(`\bR-[0-9]{2}\b`)
var shaRE = regexp.MustCompile(`^[0-9a-f]{40}$`)

func validate(root string) []string {
	var errs []string
	fail := func(format string, args ...any) { errs = append(errs, fmt.Sprintf(format, args...)) }
	safe := func(rel string) bool {
		clean := filepath.Clean(filepath.FromSlash(rel))
		return rel != "" && !filepath.IsAbs(clean) && clean != ".." && !strings.HasPrefix(clean, ".."+string(filepath.Separator))
	}
	read := func(rel string) []byte {
		if !safe(rel) {
			fail("unsafe path: %s", rel)
			return nil
		}
		b, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel)))
		if err != nil {
			fail("read %s: %v", rel, err)
			return nil
		}
		return b
	}
	exists := func(rel string) {
		if !safe(rel) {
			fail("unsafe path: %s", rel)
			return
		}
		if _, err := os.Stat(filepath.Join(root, filepath.FromSlash(rel))); err != nil {
			fail("missing %s: %v", rel, err)
		}
	}
	for _, p := range []string{"go.mod", "README.md", "AGENTS.md", "CLAUDE.md", "GEMINI.md", "docs/README.md", "docs/constitution.md", "docs/implementation-status.md", "docs/agent/task-router.md", "docs/agent/code-navigation.md", "docs/agent/verification-map.md", "docs/product/vision.md", "docs/architecture.md", "docs/roadmap.md", "api/openapi.yaml"} {
		exists(p)
	}
	for _, p := range []string{"CLAUDE.md", "GEMINI.md"} {
		if strings.TrimSpace(string(read(p))) != "@AGENTS.md" {
			fail("%s must be a thin @AGENTS.md import", p)
		}
	}
	for _, v := range []struct {
		path  string
		limit int
	}{{"AGENTS.md", 5120}, {"docs/agent/task-router.md", 8192}} {
		if n := len(read(v.path)); n > v.limit {
			fail("%s exceeds %d byte cap (%d)", v.path, v.limit, n)
		}
	}
	var idx index
	if err := json.Unmarshal(read("docs/agent/component-index.json"), &idx); err != nil {
		fail("invalid component index: %v", err)
	} else {
		if idx.Version != 1 || !shaRE.MatchString(idx.Baseline) || len(idx.Components) == 0 {
			fail("index version, source baseline or component list invalid")
		}
		ids := map[string]bool{}
		reqs := map[string]bool{}
		for _, id := range requirementRE.FindAllString(string(read("docs/product/vision.md")), -1) {
			reqs[id] = true
		}
		for _, c := range idx.Components {
			if !componentRE.MatchString(c.ID) || ids[c.ID] {
				fail("invalid or duplicate component ID %q", c.ID)
			}
			ids[c.ID] = true
			switch c.Status {
			case "implemented", "configured":
				if len(c.Actual) == 0 {
					fail("%s needs actual paths", c.ID)
				}
				for _, p := range append(append([]string{}, c.Actual...), c.Tests...) {
					exists(p)
				}
			case "planned", "deferred":
				if len(c.Actual)+len(c.Tests) != 0 || len(c.Target) == 0 {
					fail("%s must separate planned targets from actual paths", c.ID)
				}
			case "blocked":
				for _, p := range append(append([]string{}, c.Actual...), c.Tests...) {
					exists(p)
				}
			default:
				fail("%s invalid status %q", c.ID, c.Status)
			}
			for _, p := range c.Target {
				if !safe(p) {
					fail("%s unsafe target %s", c.ID, p)
				}
			}
			exists(c.Contract)
			if len(c.Requirements) == 0 {
				fail("%s missing requirements", c.ID)
			}
			for _, r := range c.Requirements {
				if !reqs[r] {
					fail("%s unknown requirement %s", c.ID, r)
				}
			}
		}
	}
	checkLinks := func(rel string) {
		b := read(rel)
		fenced := false
		marker := ""
		for _, line := range strings.Split(string(b), "\n") {
			trim := strings.TrimSpace(line)
			if strings.HasPrefix(trim, "```") || strings.HasPrefix(trim, "~~~") {
				m := trim[:3]
				if !fenced {
					fenced = true
					marker = m
					continue
				}
				if m == marker {
					fenced = false
					continue
				}
			}
			if fenced {
				continue
			}
			for _, match := range linkRE.FindAllStringSubmatch(line, -1) {
				dest := match[1]
				if strings.HasPrefix(dest, "#") || strings.Contains(dest, "://") || strings.HasPrefix(dest, "mailto:") {
					continue
				}
				dest = strings.SplitN(dest, "#", 2)[0]
				if dest == "" {
					continue
				}
				if filepath.IsAbs(filepath.FromSlash(dest)) {
					fail("absolute local link %s in %s", dest, rel)
					continue
				}
				resolved := filepath.Clean(filepath.Join(filepath.Dir(rel), filepath.FromSlash(dest)))
				if !safe(resolved) {
					fail("link escapes repo: %s in %s", dest, rel)
					continue
				}
				if _, err := os.Stat(filepath.Join(root, resolved)); err != nil {
					fail("broken link %s in %s", dest, rel)
				}
			}
		}
	}
	for _, p := range []string{"README.md", "AGENTS.md", "CLAUDE.md", "GEMINI.md"} {
		checkLinks(p)
	}
	for _, dir := range []string{"docs", ".agents/skills"} {
		err := filepath.WalkDir(filepath.Join(root, dir), func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if !d.IsDir() && strings.HasSuffix(p, ".md") {
				rel, e := filepath.Rel(root, p)
				if e != nil {
					return e
				}
				checkLinks(rel)
			}
			return nil
		})
		if err != nil {
			fail("walk %s: %v", dir, err)
		}
	}
	return errs
}

func main() {
	errs := validate(".")
	if len(errs) > 0 {
		for _, e := range errs {
			fmt.Fprintln(os.Stderr, e)
		}
		fmt.Fprintf(os.Stderr, "doccheck: FAIL (%d findings)\n", len(errs))
		os.Exit(1)
	}
	fmt.Println("doccheck: PASS (structural checks only; semantic drift and agent token usage not measured)")
}
