// Command testevidence parses native Go `go test -json` streams, enforces the
// repository's mandatory-test manifest (ci/mandatory-tests.json), records
// sanitized structured JSON/Markdown evidence without leaking secrets, and
// evaluates the deterministic `ci-required` aggregate merge gate (CIH-PR01 WP-05 & WP-07).
package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

type stringList []string

func (s *stringList) String() string { return strings.Join(*s, ",") }
func (s *stringList) Set(v string) error {
	*s = append(*s, v)
	return nil
}

// Manifest mirrors ci/mandatory-tests.json.
type Manifest struct {
	SchemaVersion  int                    `json:"schema_version"`
	Description    string                 `json:"description"`
	RequiredCIJobs []string               `json:"required_ci_jobs"`
	RequiredChecks map[string][]string    `json:"required_checks,omitempty"`
	Suites         map[string]SuiteConfig `json:"suites"`
}

// SuiteConfig declares required packages, mandatory tests/subtests, and
// explicitly classified optional skips for one CI test suite.
type SuiteConfig struct {
	Scope                string             `json:"scope"`
	RequiredPackages     []string           `json:"required_packages"`
	MandatoryTests       []string           `json:"mandatory_tests"`
	AllowedOptionalSkips []OptionalSkipRule `json:"allowed_optional_skips"`
}

// OptionalSkipRule explicitly classifies an expected optional or helper skip.
type OptionalSkipRule struct {
	Pattern string `json:"pattern"`
	Reason  string `json:"reason"`
}

// goTestEvent matches `go test -json` event records.
type goTestEvent struct {
	Time    time.Time `json:"Time"`
	Action  string    `json:"Action"`
	Package string    `json:"Package"`
	Test    string    `json:"Test"`
	Elapsed float64   `json:"Elapsed"`
}

// OutcomeCounts tallies observed test and subtest results.
type OutcomeCounts struct {
	Pass          int `json:"pass"`
	Fail          int `json:"fail"`
	Skip          int `json:"skip"`
	TestsTotal    int `json:"tests_total"`
	SubtestsTotal int `json:"subtests_total"`
}

// CoverageSummary records baseline statement coverage without enforcing an arbitrary threshold.
type CoverageSummary struct {
	ProfilePresent    bool    `json:"profile_present"`
	StatementsCovered int64   `json:"statements_covered"`
	StatementsTotal   int64   `json:"statements_total"`
	StatementPercent  float64 `json:"statement_percent"`
}

// ClassifiedSkip records an observed skip matched to an explicit manifest rule.
type ClassifiedSkip struct {
	Test   string `json:"test"`
	Reason string `json:"reason"`
}

// TestOutcomeRecord records one sanitized test/subtest verdict (never raw logs/secrets).
type TestOutcomeRecord struct {
	Package        string  `json:"package"`
	Test           string  `json:"test"`
	Outcome        string  `json:"outcome"`
	ElapsedSeconds float64 `json:"elapsed_seconds"`
}

// CheckRecord records a discrete assertion for non-go-test jobs (contract/security/container smoke).
type CheckRecord struct {
	Name   string `json:"name"`
	Status string `json:"status"`
}

// EvidenceReport is the sanitized machine-readable artifact uploaded by each CI job.
type EvidenceReport struct {
	SchemaVersion                    int                 `json:"schema_version"`
	GeneratedAtUTC                   string              `json:"generated_at_utc"`
	SourceCommit                     string              `json:"source_commit"`
	SourceRef                        string              `json:"source_ref,omitempty"`
	Workflow                         string              `json:"workflow,omitempty"`
	RunID                            string              `json:"run_id,omitempty"`
	JobID                            string              `json:"job_id"`
	SuiteID                          string              `json:"suite_id,omitempty"`
	QualificationScope               string              `json:"qualification_scope"`
	GoVersion                        string              `json:"go_version,omitempty"`
	ToolVersions                     map[string]string   `json:"tool_versions,omitempty"`
	FixtureImages                    []string            `json:"fixture_images,omitempty"`
	TestExitCode                     int                 `json:"test_exit_code"`
	Verdict                          string              `json:"verdict"`
	FailureReasons                   []string            `json:"failure_reasons,omitempty"`
	DurationSeconds                  float64             `json:"duration_seconds"`
	PackagesTested                   []string            `json:"packages_tested,omitempty"`
	PackagesPassed                   []string            `json:"packages_passed,omitempty"`
	Counts                           OutcomeCounts       `json:"counts"`
	Coverage                         CoverageSummary     `json:"coverage"`
	MandatoryExpectedCount           int                 `json:"mandatory_expected_count"`
	MandatoryPassed                  []string            `json:"mandatory_passed,omitempty"`
	MissingMandatoryTests            []string            `json:"missing_mandatory_tests,omitempty"`
	FailedMandatoryTests             []string            `json:"failed_mandatory_tests,omitempty"`
	UnexpectedlySkippedMandatoryTest []string            `json:"unexpectedly_skipped_mandatory_tests,omitempty"`
	ClassifiedOptionalSkips          []ClassifiedSkip    `json:"classified_optional_skips,omitempty"`
	UnclassifiedSkippedTests         []string            `json:"unclassified_skipped_tests,omitempty"`
	Checks                           []CheckRecord       `json:"checks,omitempty"`
	TestOutcomes                     []TestOutcomeRecord `json:"test_outcomes,omitempty"`
}

// NeedsJob mirrors GitHub Actions `needs.<job>` entries.
type NeedsJob struct {
	Result string `json:"result"`
}

// AggregateReport summarizes the `ci-required` merge gate across all mandatory jobs.
type AggregateReport struct {
	SchemaVersion  int                   `json:"schema_version"`
	GeneratedAtUTC string                `json:"generated_at_utc"`
	ExpectedCommit string                `json:"expected_commit,omitempty"`
	Verdict        string                `json:"verdict"`
	FailureReasons []string              `json:"failure_reasons,omitempty"`
	Jobs           []AggregateJobSummary `json:"jobs"`
}

// AggregateJobSummary captures one upstream job's status and evidence verification result.
type AggregateJobSummary struct {
	JobID              string `json:"job_id"`
	NeedsResult        string `json:"needs_result"`
	EvidenceFound      bool   `json:"evidence_found"`
	EvidenceVerdict    string `json:"evidence_verdict,omitempty"`
	EvidenceCommit     string `json:"evidence_commit,omitempty"`
	QualificationScope string `json:"qualification_scope,omitempty"`
	MandatoryExpected  int    `json:"mandatory_expected"`
	MandatoryPassed    int    `json:"mandatory_passed"`
	TestPassCount      int    `json:"test_pass_count"`
	TestFailCount      int    `json:"test_fail_count"`
	TestSkipCount      int    `json:"test_skip_count"`
	GateStatus         string `json:"gate_status"`
	GateFailureDetail  string `json:"gate_failure_detail,omitempty"`
}

func loadManifest(p string) (Manifest, error) {
	raw, err := os.ReadFile(p)
	if err != nil {
		return Manifest{}, fmt.Errorf("read manifest %s: %w", p, err)
	}
	var m Manifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return Manifest{}, fmt.Errorf("parse manifest %s: %w", p, err)
	}
	if m.SchemaVersion != 1 {
		return Manifest{}, fmt.Errorf("unsupported manifest schema_version %d", m.SchemaVersion)
	}
	return m, nil
}

// VerifyOptions configures Go JSON test verification.
type VerifyOptions struct {
	JSONFiles       []string
	ManifestPath    string
	SuiteID         string
	JobID           string
	SourceCommit    string
	SourceRef       string
	Workflow        string
	RunID           string
	GoVersion       string
	ToolVersions    map[string]string
	FixtureImages   []string
	ScopeOverride   string
	CoverageFile    string
	TestExitCode    int
	RequireSubtests []string
}

// VerifyGoTestEvents parses native `go test -json` event streams and evaluates
// mandatory-test accounting, unexpected skips, exit status preservation, and
// baseline coverage.
func VerifyGoTestEvents(opts VerifyOptions) (EvidenceReport, error) {
	m, err := loadManifest(opts.ManifestPath)
	if err != nil {
		return EvidenceReport{}, err
	}
	suite, ok := m.Suites[opts.SuiteID]
	if !ok {
		return EvidenceReport{}, fmt.Errorf("suite %q not found in manifest %s", opts.SuiteID, opts.ManifestPath)
	}

	jobID := opts.JobID
	if jobID == "" {
		jobID = opts.SuiteID
	}
	scope := suite.Scope
	if opts.ScopeOverride != "" {
		scope = opts.ScopeOverride
	}

	rep := EvidenceReport{
		SchemaVersion:      1,
		GeneratedAtUTC:     time.Now().UTC().Format(time.RFC3339),
		SourceCommit:       opts.SourceCommit,
		SourceRef:          opts.SourceRef,
		Workflow:           opts.Workflow,
		RunID:              opts.RunID,
		JobID:              jobID,
		SuiteID:            opts.SuiteID,
		QualificationScope: scope,
		GoVersion:          opts.GoVersion,
		ToolVersions:       opts.ToolVersions,
		FixtureImages:      opts.FixtureImages,
		TestExitCode:       opts.TestExitCode,
		Verdict:            "PASS",
	}

	if opts.TestExitCode != 0 {
		rep.FailureReasons = append(rep.FailureReasons, fmt.Sprintf("go test exited with non-zero status %d", opts.TestExitCode))
	}
	if len(opts.JSONFiles) == 0 {
		rep.FailureReasons = append(rep.FailureReasons, "no go test -json input files provided")
		rep.Verdict = "FAIL"
		return rep, nil
	}

	pkgSeen := make(map[string]bool)
	pkgTerminal := make(map[string]string) // pkg -> pass|fail|skip|build-fail
	testOutcome := make(map[string]string) // pkg::test -> pass|fail|skip
	testElapsed := make(map[string]float64)
	var totalPkgDuration float64
	eventCount := 0

	for _, jf := range opts.JSONFiles {
		f, err := os.Open(jf)
		if err != nil {
			rep.FailureReasons = append(rep.FailureReasons, fmt.Sprintf("open json file %s: %v", filepath.Base(jf), err))
			continue
		}
		err = parseGoTestJSONStream(f, func(ev goTestEvent) {
			eventCount++
			if ev.Package != "" {
				pkgSeen[ev.Package] = true
			}
			if ev.Test == "" {
				switch ev.Action {
				case "fail", "build-fail":
					if ev.Package != "" {
						pkgTerminal[ev.Package] = ev.Action
					}
					rep.FailureReasons = append(rep.FailureReasons, fmt.Sprintf("package failed: %s (%s)", ev.Package, ev.Action))
				case "pass":
					if ev.Package != "" {
						pkgTerminal[ev.Package] = "pass"
					}
					totalPkgDuration += ev.Elapsed
				case "skip":
					if ev.Package != "" && pkgTerminal[ev.Package] == "" {
						pkgTerminal[ev.Package] = "skip"
					}
				}
				return
			}
			key := ev.Package + "::" + ev.Test
			switch ev.Action {
			case "pass", "fail", "skip":
				testOutcome[key] = ev.Action
				testElapsed[key] = ev.Elapsed
			}
		})
		_ = f.Close()
		if err != nil {
			rep.FailureReasons = append(rep.FailureReasons, fmt.Sprintf("malformed go test -json stream in %s: %v", filepath.Base(jf), err))
		}
	}

	if eventCount == 0 {
		rep.FailureReasons = append(rep.FailureReasons, "empty go test -json event stream (0 events)")
	}

	rep.DurationSeconds = totalPkgDuration
	for p := range pkgSeen {
		rep.PackagesTested = append(rep.PackagesTested, p)
	}
	slices.Sort(rep.PackagesTested)
	for p, term := range pkgTerminal {
		if term == "pass" {
			rep.PackagesPassed = append(rep.PackagesPassed, p)
		}
	}
	slices.Sort(rep.PackagesPassed)

	// CIH-F04: Verify every required package appeared AND emitted a terminal `pass` event.
	for _, reqPkg := range suite.RequiredPackages {
		if !pkgSeen[reqPkg] {
			rep.FailureReasons = append(rep.FailureReasons, fmt.Sprintf("required package missing from test run: %s", reqPkg))
		} else if pkgTerminal[reqPkg] != "pass" {
			rep.FailureReasons = append(rep.FailureReasons, fmt.Sprintf("required package missing terminal pass event: %s (observed=%q)", reqPkg, pkgTerminal[reqPkg]))
		}
	}

	// Build sorted test outcomes & counts, and classify skips.
	keys := make([]string, 0, len(testOutcome))
	for k := range testOutcome {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	for _, k := range keys {
		outcome := testOutcome[k]
		pkg, testName, _ := strings.Cut(k, "::")
		isSubtest := strings.Contains(testName, "/")
		if isSubtest {
			rep.Counts.SubtestsTotal++
		} else {
			rep.Counts.TestsTotal++
		}
		switch outcome {
		case "pass":
			rep.Counts.Pass++
		case "fail":
			rep.Counts.Fail++
		case "skip":
			rep.Counts.Skip++
			if reason, matched := matchOptionalSkip(k, suite.AllowedOptionalSkips); matched {
				rep.ClassifiedOptionalSkips = append(rep.ClassifiedOptionalSkips, ClassifiedSkip{
					Test:   k,
					Reason: reason,
				})
			} else {
				rep.UnclassifiedSkippedTests = append(rep.UnclassifiedSkippedTests, k)
			}
		}
		rep.TestOutcomes = append(rep.TestOutcomes, TestOutcomeRecord{
			Package:        pkg,
			Test:           testName,
			Outcome:        outcome,
			ElapsedSeconds: testElapsed[k],
		})
	}

	// Verify all mandatory tests (plus any CLI-requested extra mandatory subtests).
	mandatory := append([]string(nil), suite.MandatoryTests...)
	for _, extra := range opts.RequireSubtests {
		extra = strings.TrimSpace(extra)
		if extra != "" && !slices.Contains(mandatory, extra) {
			mandatory = append(mandatory, extra)
		}
	}
	rep.MandatoryExpectedCount = len(mandatory)

	for _, req := range mandatory {
		out, found := testOutcome[req]
		if !found {
			rep.MissingMandatoryTests = append(rep.MissingMandatoryTests, req)
			continue
		}
		switch out {
		case "pass":
			rep.MandatoryPassed = append(rep.MandatoryPassed, req)
		case "skip":
			rep.UnexpectedlySkippedMandatoryTest = append(rep.UnexpectedlySkippedMandatoryTest, req)
		case "fail":
			rep.FailedMandatoryTests = append(rep.FailedMandatoryTests, req)
		}
	}

	if len(rep.MissingMandatoryTests) > 0 {
		rep.FailureReasons = append(rep.FailureReasons, fmt.Sprintf("missing %d mandatory test(s): %s", len(rep.MissingMandatoryTests), strings.Join(rep.MissingMandatoryTests, ", ")))
	}
	if len(rep.UnexpectedlySkippedMandatoryTest) > 0 {
		rep.FailureReasons = append(rep.FailureReasons, fmt.Sprintf("unexpectedly skipped %d mandatory test(s): %s", len(rep.UnexpectedlySkippedMandatoryTest), strings.Join(rep.UnexpectedlySkippedMandatoryTest, ", ")))
	}
	if len(rep.FailedMandatoryTests) > 0 {
		rep.FailureReasons = append(rep.FailureReasons, fmt.Sprintf("failed %d mandatory test(s): %s", len(rep.FailedMandatoryTests), strings.Join(rep.FailedMandatoryTests, ", ")))
	}
	if rep.Counts.Fail > 0 && len(rep.FailedMandatoryTests) == 0 {
		rep.FailureReasons = append(rep.FailureReasons, fmt.Sprintf("%d test(s) failed", rep.Counts.Fail))
	}
	if len(rep.UnclassifiedSkippedTests) > 0 {
		rep.FailureReasons = append(rep.FailureReasons, fmt.Sprintf("%d unclassified skipped test(s): %s", len(rep.UnclassifiedSkippedTests), strings.Join(rep.UnclassifiedSkippedTests, ", ")))
	}

	// Optional baseline coverage parsing (measurement only; no arbitrary threshold).
	if opts.CoverageFile != "" {
		cov, covErr := parseCoverageProfile(opts.CoverageFile)
		if covErr != nil {
			rep.FailureReasons = append(rep.FailureReasons, fmt.Sprintf("parse coverage profile: %v", covErr))
		} else {
			rep.Coverage = cov
		}
	}

	if len(rep.FailureReasons) > 0 {
		rep.Verdict = "FAIL"
	}
	return rep, nil
}

func parseGoTestJSONStream(r io.Reader, onEvent func(goTestEvent)) error {
	scanner := bufio.NewScanner(r)
	// Allow long test output lines (up to 4 MiB) without truncation errors.
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	lineNo := 0
	for scanner.Scan() {
		lineNo++
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var ev goTestEvent
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			return fmt.Errorf("line %d: %w", lineNo, err)
		}
		if ev.Action == "" {
			return fmt.Errorf("line %d: missing Action field", lineNo)
		}
		onEvent(ev)
	}
	return scanner.Err()
}

func matchOptionalSkip(fullTestName string, rules []OptionalSkipRule) (string, bool) {
	pkg, testName, _ := strings.Cut(fullTestName, "::")
	topTest, _, _ := strings.Cut(testName, "/")
	topKey := pkg + "::" + topTest
	for _, r := range rules {
		if matchGlob(r.Pattern, fullTestName) || matchGlob(r.Pattern, topKey) {
			return r.Reason, true
		}
	}
	return "", false
}

func matchGlob(pattern, value string) bool {
	// Support simple prefix/suffix '*' wildcards cleanly without path separator interference.
	if pattern == value {
		return true
	}
	if strings.HasSuffix(pattern, "*") {
		prefix := strings.TrimSuffix(pattern, "*")
		if strings.HasPrefix(value, prefix) {
			return true
		}
	}
	matched, err := path.Match(pattern, value)
	return err == nil && matched
}

func parseCoverageProfile(p string) (CoverageSummary, error) {
	f, err := os.Open(p)
	if err != nil {
		return CoverageSummary{}, err
	}
	defer f.Close()

	var covered, total int64
	scanner := bufio.NewScanner(f)
	lineNo := 0
	for scanner.Scan() {
		lineNo++
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "mode:") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 3 {
			return CoverageSummary{}, fmt.Errorf("line %d: unexpected coverage record format", lineNo)
		}
		stmts, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil || stmts < 0 {
			return CoverageSummary{}, fmt.Errorf("line %d: invalid statement count", lineNo)
		}
		cnt, err := strconv.ParseInt(fields[2], 10, 64)
		if err != nil || cnt < 0 {
			return CoverageSummary{}, fmt.Errorf("line %d: invalid hit count", lineNo)
		}
		total += stmts
		if cnt > 0 {
			covered += stmts
		}
	}
	if err := scanner.Err(); err != nil {
		return CoverageSummary{}, err
	}
	pct := 0.0
	if total > 0 {
		pct = (float64(covered) / float64(total)) * 100.0
	}
	return CoverageSummary{
		ProfilePresent:    true,
		StatementsCovered: covered,
		StatementsTotal:   total,
		StatementPercent:  pct,
	}, nil
}

// AggregateOptions configures the WP-07 `ci-required` merge gate evaluation.
type AggregateOptions struct {
	ManifestPath   string
	NeedsJSON      string
	EvidenceDir    string
	ExpectedCommit string
	ExpectedRunID  string
}

// EvaluateAggregateGate enforces that EVERY required upstream job succeeded AND
// produced valid, unique, schema-v1, run/commit-matching, PASS evidence covering
// all mandatory tests, required package terminal passes, and required non-test checks (CIH-F04).
func EvaluateAggregateGate(opts AggregateOptions) (AggregateReport, error) {
	m, err := loadManifest(opts.ManifestPath)
	if err != nil {
		return AggregateReport{}, err
	}
	if len(m.RequiredCIJobs) == 0 {
		return AggregateReport{}, errors.New("manifest defines zero required_ci_jobs")
	}

	needsRaw := strings.TrimSpace(opts.NeedsJSON)
	if strings.HasPrefix(needsRaw, "@") {
		b, err := os.ReadFile(strings.TrimPrefix(needsRaw, "@"))
		if err != nil {
			return AggregateReport{}, fmt.Errorf("read needs json file: %w", err)
		}
		needsRaw = string(b)
	}
	needs := make(map[string]NeedsJob)
	if err := json.Unmarshal([]byte(needsRaw), &needs); err != nil {
		return AggregateReport{}, fmt.Errorf("parse needs JSON: %w", err)
	}

	// Discover all *.json evidence files under EvidenceDir keyed by job_id; detect duplicates (CIH-F04).
	evidenceByJob := make(map[string]EvidenceReport)
	evidenceCountByJob := make(map[string]int)
	var walkErrs []string
	if opts.EvidenceDir != "" {
		_ = filepath.WalkDir(opts.EvidenceDir, func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				walkErrs = append(walkErrs, err.Error())
				return nil
			}
			if d.IsDir() || !strings.HasSuffix(d.Name(), ".json") {
				return nil
			}
			raw, rerr := os.ReadFile(p)
			if rerr != nil {
				walkErrs = append(walkErrs, fmt.Sprintf("read %s: %v", d.Name(), rerr))
				return nil
			}
			var er EvidenceReport
			if uerr := json.Unmarshal(raw, &er); uerr != nil {
				walkErrs = append(walkErrs, fmt.Sprintf("malformed evidence %s: %v", d.Name(), uerr))
				return nil
			}
			if er.JobID == "" {
				walkErrs = append(walkErrs, fmt.Sprintf("evidence file %s missing job_id", d.Name()))
				return nil
			}
			evidenceCountByJob[er.JobID]++
			if evidenceCountByJob[er.JobID] == 1 {
				evidenceByJob[er.JobID] = er
			}
			return nil
		})
	}

	agg := AggregateReport{
		SchemaVersion:  1,
		GeneratedAtUTC: time.Now().UTC().Format(time.RFC3339),
		ExpectedCommit: opts.ExpectedCommit,
		Verdict:        "PASS",
	}
	for _, we := range walkErrs {
		agg.FailureReasons = append(agg.FailureReasons, we)
	}

	for _, jobID := range m.RequiredCIJobs {
		js := AggregateJobSummary{
			JobID:      jobID,
			GateStatus: "PASS",
		}
		nj, ok := needs[jobID]
		if !ok {
			js.NeedsResult = "missing"
			js.GateStatus = "FAIL"
			js.GateFailureDetail = "upstream job missing from needs context"
			agg.FailureReasons = append(agg.FailureReasons, fmt.Sprintf("%s: %s", jobID, js.GateFailureDetail))
			agg.Jobs = append(agg.Jobs, js)
			continue
		}
		js.NeedsResult = nj.Result
		if nj.Result != "success" {
			js.GateStatus = "FAIL"
			js.GateFailureDetail = fmt.Sprintf("upstream job result is %q (must be \"success\")", nj.Result)
			agg.FailureReasons = append(agg.FailureReasons, fmt.Sprintf("%s: %s", jobID, js.GateFailureDetail))
		}

		er, found := evidenceByJob[jobID]
		if !found {
			js.GateStatus = "FAIL"
			detail := "required evidence JSON artifact missing"
			if js.GateFailureDetail != "" {
				js.GateFailureDetail += "; " + detail
			} else {
				js.GateFailureDetail = detail
			}
			agg.FailureReasons = append(agg.FailureReasons, fmt.Sprintf("%s: %s", jobID, detail))
			agg.Jobs = append(agg.Jobs, js)
			continue
		}

		js.EvidenceFound = true
		js.EvidenceVerdict = er.Verdict
		js.EvidenceCommit = er.SourceCommit
		js.QualificationScope = er.QualificationScope
		js.MandatoryExpected = er.MandatoryExpectedCount
		js.MandatoryPassed = len(er.MandatoryPassed)
		js.TestPassCount = er.Counts.Pass
		js.TestFailCount = er.Counts.Fail
		js.TestSkipCount = er.Counts.Skip

		var evErrs []string
		// CIH-F04 fail-closed checks:
		if evidenceCountByJob[jobID] > 1 {
			evErrs = append(evErrs, fmt.Sprintf("duplicate evidence records (%d) found for job %s", evidenceCountByJob[jobID], jobID))
		}
		if er.SchemaVersion != 1 {
			evErrs = append(evErrs, fmt.Sprintf("unsupported evidence schema_version %d (want 1)", er.SchemaVersion))
		}
		if er.Verdict != "PASS" {
			evErrs = append(evErrs, fmt.Sprintf("evidence verdict=%q", er.Verdict))
		}
		// Reject contradictory PASS verdict with non-zero exit code, failed tests/checks, or failure reasons.
		if er.TestExitCode != 0 {
			evErrs = append(evErrs, fmt.Sprintf("contradictory non-zero test_exit_code=%d", er.TestExitCode))
		}
		if er.Counts.Fail > 0 || len(er.FailedMandatoryTests) > 0 || len(er.FailureReasons) > 0 {
			evErrs = append(evErrs, fmt.Sprintf("contradictory failure state (fail_count=%d failed_mandatory=%d reasons=%d)",
				er.Counts.Fail, len(er.FailedMandatoryTests), len(er.FailureReasons)))
		}
		for _, chk := range er.Checks {
			if strings.ToUpper(strings.TrimSpace(chk.Status)) != "PASS" {
				evErrs = append(evErrs, fmt.Sprintf("check assertion %q status=%q (want PASS)", chk.Name, chk.Status))
			}
		}
		if opts.ExpectedCommit != "" && er.SourceCommit != opts.ExpectedCommit {
			evErrs = append(evErrs, fmt.Sprintf("evidence commit %q != expected %q", er.SourceCommit, opts.ExpectedCommit))
		}
		if opts.ExpectedRunID != "" && er.RunID != opts.ExpectedRunID {
			evErrs = append(evErrs, fmt.Sprintf("evidence run_id %q != expected %q", er.RunID, opts.ExpectedRunID))
		}
		if len(er.MissingMandatoryTests) > 0 {
			evErrs = append(evErrs, fmt.Sprintf("%d missing mandatory tests", len(er.MissingMandatoryTests)))
		}
		if len(er.UnexpectedlySkippedMandatoryTest) > 0 {
			evErrs = append(evErrs, fmt.Sprintf("%d unexpectedly skipped mandatory tests", len(er.UnexpectedlySkippedMandatoryTest)))
		}
		if len(er.UnclassifiedSkippedTests) > 0 {
			evErrs = append(evErrs, fmt.Sprintf("%d unclassified skipped tests", len(er.UnclassifiedSkippedTests)))
		}
		// Cross-check manifest suite mandatory tests AND required package terminal passes.
		if suiteCfg, isSuite := m.Suites[jobID]; isSuite {
			passedPkgs := make(map[string]bool, len(er.PackagesPassed))
			for _, p := range er.PackagesPassed {
				passedPkgs[p] = true
			}
			for _, reqPkg := range suiteCfg.RequiredPackages {
				if !passedPkgs[reqPkg] {
					evErrs = append(evErrs, fmt.Sprintf("required package terminal pass missing: %s", reqPkg))
				}
			}
			passedSet := make(map[string]bool, len(er.MandatoryPassed))
			for _, t := range er.MandatoryPassed {
				passedSet[t] = true
			}
			for _, reqTest := range suiteCfg.MandatoryTests {
				if !passedSet[reqTest] {
					evErrs = append(evErrs, fmt.Sprintf("manifest mandatory test not confirmed passed: %s", reqTest))
				}
			}
		}
		// Cross-check required non-test check assertions (contract-check, dependency-security, container-smoke).
		if reqChecks, hasChecks := m.RequiredChecks[jobID]; hasChecks {
			passedChecks := make(map[string]bool, len(er.Checks))
			for _, c := range er.Checks {
				if strings.ToUpper(strings.TrimSpace(c.Status)) == "PASS" {
					passedChecks[c.Name] = true
				}
			}
			for _, reqCheck := range reqChecks {
				if !passedChecks[reqCheck] {
					evErrs = append(evErrs, fmt.Sprintf("required check assertion missing or not PASS: %s", reqCheck))
				}
			}
		}

		if len(evErrs) > 0 {
			js.GateStatus = "FAIL"
			detail := strings.Join(evErrs, "; ")
			if js.GateFailureDetail != "" {
				js.GateFailureDetail += "; " + detail
			} else {
				js.GateFailureDetail = detail
			}
			agg.FailureReasons = append(agg.FailureReasons, fmt.Sprintf("%s: %s", jobID, detail))
		}

		agg.Jobs = append(agg.Jobs, js)
	}

	if len(agg.FailureReasons) > 0 {
		agg.Verdict = "FAIL"
	}
	return agg, nil
}

func renderEvidenceMarkdown(rep EvidenceReport) string {
	var b strings.Builder
	fmt.Fprintf(&b, "### EventWorks CI Evidence — `%s` (%s)\n\n", rep.JobID, rep.Verdict)
	fmt.Fprintf(&b, "- **Commit:** `%s`\n", rep.SourceCommit)
	fmt.Fprintf(&b, "- **Scope:** `%s`\n", rep.QualificationScope)
	if rep.GoVersion != "" {
		fmt.Fprintf(&b, "- **Go:** `%s`\n", rep.GoVersion)
	}
	if len(rep.FixtureImages) > 0 {
		fmt.Fprintf(&b, "- **Fixtures:** `%s`\n", strings.Join(rep.FixtureImages, "`, `"))
	}
	if rep.SuiteID != "" {
		fmt.Fprintf(&b, "- **Tests:** PASS=%d, FAIL=%d, SKIP=%d (top-level=%d, subtests=%d, duration=%.2fs)\n",
			rep.Counts.Pass, rep.Counts.Fail, rep.Counts.Skip, rep.Counts.TestsTotal, rep.Counts.SubtestsTotal, rep.DurationSeconds)
		fmt.Fprintf(&b, "- **Mandatory Accounting:** %d / %d passed (missing=%d, skipped=%d, failed=%d, unclassified_skips=%d)\n",
			len(rep.MandatoryPassed), rep.MandatoryExpectedCount, len(rep.MissingMandatoryTests),
			len(rep.UnexpectedlySkippedMandatoryTest), len(rep.FailedMandatoryTests), len(rep.UnclassifiedSkippedTests))
	}
	if rep.Coverage.ProfilePresent {
		fmt.Fprintf(&b, "- **Baseline Statement Coverage (measurement only):** %.2f%% (%d/%d)\n",
			rep.Coverage.StatementPercent, rep.Coverage.StatementsCovered, rep.Coverage.StatementsTotal)
	}
	if len(rep.Checks) > 0 {
		b.WriteString("\n| Check | Status |\n|---|---|\n")
		for _, c := range rep.Checks {
			fmt.Fprintf(&b, "| `%s` | **%s** |\n", c.Name, c.Status)
		}
	}
	if len(rep.ClassifiedOptionalSkips) > 0 {
		fmt.Fprintf(&b, "\n- **Classified Optional Skips:** %d\n", len(rep.ClassifiedOptionalSkips))
	}
	if len(rep.FailureReasons) > 0 {
		b.WriteString("\n**Failure Reasons:**\n")
		for _, r := range rep.FailureReasons {
			fmt.Fprintf(&b, "- %s\n", r)
		}
	}
	return b.String()
}

func renderAggregateMarkdown(agg AggregateReport) string {
	var b strings.Builder
	fmt.Fprintf(&b, "## EventWorks `ci-required` Aggregate Gate — **%s**\n\n", agg.Verdict)
	if agg.ExpectedCommit != "" {
		fmt.Fprintf(&b, "- **Verified Commit:** `%s`\n\n", agg.ExpectedCommit)
	}
	b.WriteString("| Job | Upstream Result | Evidence | Scope | Mandatory Passed | Gate |\n")
	b.WriteString("|---|---|---|---|---|---|\n")
	for _, j := range agg.Jobs {
		evStr := "MISSING"
		if j.EvidenceFound {
			evStr = j.EvidenceVerdict
		}
		mandStr := "-"
		if j.MandatoryExpected > 0 {
			mandStr = fmt.Sprintf("%d/%d", j.MandatoryPassed, j.MandatoryExpected)
		}
		fmt.Fprintf(&b, "| `%s` | `%s` | `%s` | `%s` | %s | **%s** |\n",
			j.JobID, j.NeedsResult, evStr, j.QualificationScope, mandStr, j.GateStatus)
	}
	if len(agg.FailureReasons) > 0 {
		b.WriteString("\n### Gate Failures\n")
		for _, r := range agg.FailureReasons {
			fmt.Fprintf(&b, "- %s\n", r)
		}
	}
	return b.String()
}

func parseKVList(items []string) map[string]string {
	if len(items) == 0 {
		return nil
	}
	m := make(map[string]string, len(items))
	for _, item := range items {
		k, v, ok := strings.Cut(item, "=")
		if ok && strings.TrimSpace(k) != "" {
			m[strings.TrimSpace(k)] = strings.TrimSpace(v)
		}
	}
	return m
}

func writeOutputs(outJSON, outMD string, payload any, md string) error {
	if outJSON != "" {
		if err := os.MkdirAll(filepath.Dir(outJSON), 0o755); err != nil {
			return err
		}
		b, err := json.MarshalIndent(payload, "", "  ")
		if err != nil {
			return err
		}
		if err := os.WriteFile(outJSON, append(b, '\n'), 0o644); err != nil {
			return err
		}
	}
	if outMD != "" {
		if err := os.MkdirAll(filepath.Dir(outMD), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(outMD, []byte(md), 0o644); err != nil {
			return err
		}
	}
	return nil
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: testevidence <verify|record-check|aggregate> [flags]")
		os.Exit(2)
	}
	sub := os.Args[1]
	args := os.Args[2:]

	switch sub {
	case "verify":
		fs := flag.NewFlagSet("verify", flag.ExitOnError)
		var opts VerifyOptions
		var jsonFiles, tools, fixtures, reqSubtests stringList
		var outJSON, outMD string
		fs.Var(&jsonFiles, "json-file", "Path to `go test -json` output file (repeatable)")
		fs.StringVar(&opts.ManifestPath, "manifest", "ci/mandatory-tests.json", "Path to mandatory-tests manifest")
		fs.StringVar(&opts.SuiteID, "suite", "", "Suite ID in manifest")
		fs.StringVar(&opts.JobID, "job", "", "CI job ID (defaults to suite ID)")
		fs.StringVar(&opts.SourceCommit, "commit", "", "Git commit SHA")
		fs.StringVar(&opts.SourceRef, "ref", "", "Git ref")
		fs.StringVar(&opts.Workflow, "workflow", "", "Workflow name")
		fs.StringVar(&opts.RunID, "run-id", "", "Workflow run ID")
		fs.StringVar(&opts.GoVersion, "go-version", "", "Go toolchain version")
		fs.Var(&tools, "tool", "Tool version k=v (repeatable)")
		fs.Var(&fixtures, "fixture", "Fixture image reference (repeatable)")
		fs.StringVar(&opts.ScopeOverride, "scope", "", "Optional qualification scope override")
		fs.StringVar(&opts.CoverageFile, "coverage-file", "", "Optional Go coverage profile path")
		fs.IntVar(&opts.TestExitCode, "test-exit-code", 0, "Actual go test process exit code")
		fs.Var(&reqSubtests, "require-subtest", "Additional mandatory pkg::Test/Subtest (repeatable)")
		fs.StringVar(&outJSON, "out-json", "", "Output evidence JSON path")
		fs.StringVar(&outMD, "out-md", "", "Output summary Markdown path")
		_ = fs.Parse(args)

		opts.JSONFiles = jsonFiles
		opts.ToolVersions = parseKVList(tools)
		opts.FixtureImages = fixtures
		opts.RequireSubtests = reqSubtests

		rep, err := VerifyGoTestEvents(opts)
		if err != nil {
			fmt.Fprintf(os.Stderr, "testevidence verify error: %v\n", err)
			os.Exit(1)
		}
		md := renderEvidenceMarkdown(rep)
		if err := writeOutputs(outJSON, outMD, rep, md); err != nil {
			fmt.Fprintf(os.Stderr, "write outputs: %v\n", err)
			os.Exit(1)
		}
		fmt.Print(md)
		if rep.Verdict != "PASS" {
			os.Exit(1)
		}

	case "record-check":
		fs := flag.NewFlagSet("record-check", flag.ExitOnError)
		var jobID, commit, ref, workflow, runID, goVer, scope, outJSON, outMD string
		var tools, fixtures, checksRaw stringList
		var exitCode int
		fs.StringVar(&jobID, "job", "", "CI job ID")
		fs.StringVar(&commit, "commit", "", "Git commit SHA")
		fs.StringVar(&ref, "ref", "", "Git ref")
		fs.StringVar(&workflow, "workflow", "", "Workflow name")
		fs.StringVar(&runID, "run-id", "", "Workflow run ID")
		fs.StringVar(&goVer, "go-version", "", "Go version")
		fs.StringVar(&scope, "scope", "", "Qualification scope")
		fs.Var(&tools, "tool", "Tool version k=v (repeatable)")
		fs.Var(&fixtures, "fixture", "Fixture image reference (repeatable)")
		fs.Var(&checksRaw, "check", "Check result name=PASS|FAIL (repeatable)")
		fs.IntVar(&exitCode, "exit-code", 0, "Overall check exit code")
		fs.StringVar(&outJSON, "out-json", "", "Output evidence JSON path")
		fs.StringVar(&outMD, "out-md", "", "Output summary Markdown path")
		_ = fs.Parse(args)

		rep := EvidenceReport{
			SchemaVersion:      1,
			GeneratedAtUTC:     time.Now().UTC().Format(time.RFC3339),
			SourceCommit:       commit,
			SourceRef:          ref,
			Workflow:           workflow,
			RunID:              runID,
			JobID:              jobID,
			QualificationScope: scope,
			GoVersion:          goVer,
			ToolVersions:       parseKVList(tools),
			FixtureImages:      fixtures,
			TestExitCode:       exitCode,
			Verdict:            "PASS",
		}
		if exitCode != 0 {
			rep.FailureReasons = append(rep.FailureReasons, fmt.Sprintf("command exited with non-zero status %d", exitCode))
		}
		for _, c := range checksRaw {
			name, status, ok := strings.Cut(c, "=")
			if !ok {
				continue
			}
			st := strings.ToUpper(strings.TrimSpace(status))
			rep.Checks = append(rep.Checks, CheckRecord{Name: strings.TrimSpace(name), Status: st})
			if st != "PASS" {
				rep.FailureReasons = append(rep.FailureReasons, fmt.Sprintf("check %s status=%s", strings.TrimSpace(name), st))
			}
		}
		if len(rep.Checks) == 0 && exitCode == 0 {
			rep.FailureReasons = append(rep.FailureReasons, "no check assertions recorded")
		}
		if len(rep.FailureReasons) > 0 {
			rep.Verdict = "FAIL"
		}
		md := renderEvidenceMarkdown(rep)
		if err := writeOutputs(outJSON, outMD, rep, md); err != nil {
			fmt.Fprintf(os.Stderr, "write outputs: %v\n", err)
			os.Exit(1)
		}
		fmt.Print(md)
		if rep.Verdict != "PASS" {
			os.Exit(1)
		}

	case "aggregate":
		fs := flag.NewFlagSet("aggregate", flag.ExitOnError)
		var opts AggregateOptions
		var outJSON, outMD string
		fs.StringVar(&opts.ManifestPath, "manifest", "ci/mandatory-tests.json", "Path to mandatory-tests manifest")
		fs.StringVar(&opts.NeedsJSON, "needs-json", "", "GitHub Actions toJSON(needs) string or @file")
		fs.StringVar(&opts.EvidenceDir, "evidence-dir", "", "Directory containing downloaded evidence JSON artifacts")
		fs.StringVar(&opts.ExpectedCommit, "expected-commit", "", "Expected git commit SHA")
		fs.StringVar(&opts.ExpectedRunID, "expected-run-id", "", "Expected workflow run ID")
		fs.StringVar(&outJSON, "out-json", "", "Output aggregate JSON path")
		fs.StringVar(&outMD, "out-md", "", "Output aggregate Markdown path")
		_ = fs.Parse(args)

		agg, err := EvaluateAggregateGate(opts)
		if err != nil {
			fmt.Fprintf(os.Stderr, "testevidence aggregate error: %v\n", err)
			os.Exit(1)
		}
		md := renderAggregateMarkdown(agg)
		if err := writeOutputs(outJSON, outMD, agg, md); err != nil {
			fmt.Fprintf(os.Stderr, "write outputs: %v\n", err)
			os.Exit(1)
		}
		fmt.Print(md)
		if agg.Verdict != "PASS" {
			os.Exit(1)
		}

	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n", sub)
		os.Exit(2)
	}
}
