package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestVerifyAndAggregateGates(t *testing.T) {
	tmp := t.TempDir()
	writeTmp := func(name, content string) string {
		p := filepath.Join(tmp, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", name, err)
		}
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
		return p
	}

	manifestPath := writeTmp("manifest.json", `{
  "schema_version": 1,
  "required_ci_jobs": ["unit-job", "pg-job", "smoke-job"],
  "suites": {
    "unit-job": {
      "scope": "unit",
      "required_packages": ["example/pkg1"],
      "mandatory_tests": ["example/pkg1::TestCore"],
      "allowed_optional_skips": [
        {"pattern": "example/pkg1::TestLive*", "reason": "Requires live fixture"}
      ]
    },
    "pg-job": {
      "scope": "real-pg",
      "required_packages": ["example/pg"],
      "mandatory_tests": [
        "example/pg::TestPostgresCore",
        "example/pg::TestPostgresCore/sub_priv"
      ],
      "allowed_optional_skips": []
    }
  }
}`)

	covPath := writeTmp("cov.out", "mode: set\nexample/pkg1/a.go:1.1,5.1 4 1\nexample/pkg1/a.go:6.1,8.1 1 0\n")

	t.Run("verify_passes_with_classified_optional_skip_and_coverage", func(t *testing.T) {
		jf := writeTmp("unit-pass.jsonl", strings.Join([]string{
			`{"Action":"run","Package":"example/pkg1","Test":"TestCore"}`,
			`{"Action":"pass","Package":"example/pkg1","Test":"TestCore","Elapsed":0.12}`,
			`{"Action":"run","Package":"example/pkg1","Test":"TestLivePG"}`,
			`{"Action":"skip","Package":"example/pkg1","Test":"TestLivePG","Elapsed":0.0}`,
			`{"Action":"pass","Package":"example/pkg1","Elapsed":0.15}`,
		}, "\n")+"\n")

		rep, err := VerifyGoTestEvents(VerifyOptions{
			JSONFiles:    []string{jf},
			ManifestPath: manifestPath,
			SuiteID:      "unit-job",
			SourceCommit: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			CoverageFile: covPath,
			TestExitCode: 0,
		})
		if err != nil {
			t.Fatalf("VerifyGoTestEvents: %v", err)
		}
		if rep.Verdict != "PASS" {
			t.Fatalf("expected PASS, got %s (%v)", rep.Verdict, rep.FailureReasons)
		}
		if len(rep.ClassifiedOptionalSkips) != 1 || len(rep.UnclassifiedSkippedTests) != 0 {
			t.Fatalf("expected 1 classified optional skip, got classified=%v unclassified=%v",
				rep.ClassifiedOptionalSkips, rep.UnclassifiedSkippedTests)
		}
		if !rep.Coverage.ProfilePresent || rep.Coverage.StatementsCovered != 4 || rep.Coverage.StatementsTotal != 5 {
			t.Fatalf("unexpected coverage summary: %+v", rep.Coverage)
		}
	})

	t.Run("verify_fails_on_missing_mandatory_test", func(t *testing.T) {
		jf := writeTmp("pg-missing.jsonl", strings.Join([]string{
			`{"Action":"run","Package":"example/pg","Test":"TestPostgresCore"}`,
			`{"Action":"pass","Package":"example/pg","Test":"TestPostgresCore","Elapsed":0.2}`,
			`{"Action":"pass","Package":"example/pg","Elapsed":0.2}`,
		}, "\n")+"\n")

		rep, err := VerifyGoTestEvents(VerifyOptions{
			JSONFiles:    []string{jf},
			ManifestPath: manifestPath,
			SuiteID:      "pg-job",
			TestExitCode: 0,
		})
		if err != nil {
			t.Fatalf("VerifyGoTestEvents: %v", err)
		}
		if rep.Verdict != "FAIL" || len(rep.MissingMandatoryTests) != 1 {
			t.Fatalf("expected FAIL with 1 missing mandatory subtest, got verdict=%s missing=%v", rep.Verdict, rep.MissingMandatoryTests)
		}
	})

	t.Run("verify_fails_on_unexpectedly_skipped_mandatory_test", func(t *testing.T) {
		jf := writeTmp("pg-skip.jsonl", strings.Join([]string{
			`{"Action":"skip","Package":"example/pg","Test":"TestPostgresCore","Elapsed":0.0}`,
			`{"Action":"skip","Package":"example/pg","Test":"TestPostgresCore/sub_priv","Elapsed":0.0}`,
			`{"Action":"pass","Package":"example/pg","Elapsed":0.01}`,
		}, "\n")+"\n")

		rep, err := VerifyGoTestEvents(VerifyOptions{
			JSONFiles:    []string{jf},
			ManifestPath: manifestPath,
			SuiteID:      "pg-job",
			TestExitCode: 0,
		})
		if err != nil {
			t.Fatalf("VerifyGoTestEvents: %v", err)
		}
		if rep.Verdict != "FAIL" || len(rep.UnexpectedlySkippedMandatoryTest) != 2 {
			t.Fatalf("expected FAIL with 2 unexpectedly skipped mandatory tests, got verdict=%s skipped=%v", rep.Verdict, rep.UnexpectedlySkippedMandatoryTest)
		}
	})

	t.Run("verify_fails_on_unclassified_skip", func(t *testing.T) {
		jf := writeTmp("unit-unclassified-skip.jsonl", strings.Join([]string{
			`{"Action":"pass","Package":"example/pkg1","Test":"TestCore","Elapsed":0.1}`,
			`{"Action":"skip","Package":"example/pkg1","Test":"TestUnexpectedSkip","Elapsed":0.0}`,
			`{"Action":"pass","Package":"example/pkg1","Elapsed":0.1}`,
		}, "\n")+"\n")

		rep, err := VerifyGoTestEvents(VerifyOptions{
			JSONFiles:    []string{jf},
			ManifestPath: manifestPath,
			SuiteID:      "unit-job",
			TestExitCode: 0,
		})
		if err != nil {
			t.Fatalf("VerifyGoTestEvents: %v", err)
		}
		if rep.Verdict != "FAIL" || len(rep.UnclassifiedSkippedTests) != 1 {
			t.Fatalf("expected FAIL on unclassified skip, got verdict=%s unclassified=%v", rep.Verdict, rep.UnclassifiedSkippedTests)
		}
	})

	t.Run("verify_preserves_nonzero_test_exit_code", func(t *testing.T) {
		jf := writeTmp("unit-exit1.jsonl", strings.Join([]string{
			`{"Action":"pass","Package":"example/pkg1","Test":"TestCore","Elapsed":0.1}`,
			`{"Action":"pass","Package":"example/pkg1","Elapsed":0.1}`,
		}, "\n")+"\n")

		rep, err := VerifyGoTestEvents(VerifyOptions{
			JSONFiles:    []string{jf},
			ManifestPath: manifestPath,
			SuiteID:      "unit-job",
			TestExitCode: 1,
		})
		if err != nil {
			t.Fatalf("VerifyGoTestEvents: %v", err)
		}
		if rep.Verdict != "FAIL" {
			t.Fatalf("non-zero test exit code MUST yield FAIL even when JSON stream looks clean")
		}
	})

	t.Run("verify_fails_on_malformed_json_stream", func(t *testing.T) {
		jf := writeTmp("malformed.jsonl", "{not-json\n")
		rep, err := VerifyGoTestEvents(VerifyOptions{
			JSONFiles:    []string{jf},
			ManifestPath: manifestPath,
			SuiteID:      "unit-job",
		})
		if err != nil {
			t.Fatalf("VerifyGoTestEvents: %v", err)
		}
		if rep.Verdict != "FAIL" {
			t.Fatalf("malformed JSON stream MUST fail")
		}
	})

	// --- WP-07 Aggregate Gate (`ci-required`) Negative & Positive Controls ---

	commit := "1111111111111111111111111111111111111111"
	writeEvDir := func(subDir string, reports ...EvidenceReport) string {
		dir := filepath.Join(tmp, subDir)
		for _, r := range reports {
			b, _ := json.Marshal(r)
			writeTmp(filepath.Join(subDir, r.JobID+".json"), string(b))
		}
		return dir
	}

	goodUnit := EvidenceReport{
		SchemaVersion:          1,
		JobID:                  "unit-job",
		SuiteID:                "unit-job",
		SourceCommit:           commit,
		QualificationScope:     "unit",
		Verdict:                "PASS",
		MandatoryExpectedCount: 1,
		MandatoryPassed:        []string{"example/pkg1::TestCore"},
	}
	goodPG := EvidenceReport{
		SchemaVersion:          1,
		JobID:                  "pg-job",
		SuiteID:                "pg-job",
		SourceCommit:           commit,
		QualificationScope:     "real-pg",
		Verdict:                "PASS",
		MandatoryExpectedCount: 2,
		MandatoryPassed:        []string{"example/pg::TestPostgresCore", "example/pg::TestPostgresCore/sub_priv"},
	}
	goodSmoke := EvidenceReport{
		SchemaVersion:      1,
		JobID:              "smoke-job",
		SourceCommit:       commit,
		QualificationScope: "container-smoke",
		Verdict:            "PASS",
		Checks:             []CheckRecord{{Name: "healthz", Status: "PASS"}},
	}

	allSuccessNeeds := `{"unit-job":{"result":"success"},"pg-job":{"result":"success"},"smoke-job":{"result":"success"}}`

	t.Run("aggregate_passes_when_all_jobs_succeed_with_complete_evidence", func(t *testing.T) {
		evDir := writeEvDir("ev-good", goodUnit, goodPG, goodSmoke)
		agg, err := EvaluateAggregateGate(AggregateOptions{
			ManifestPath:   manifestPath,
			NeedsJSON:      allSuccessNeeds,
			EvidenceDir:    evDir,
			ExpectedCommit: commit,
		})
		if err != nil {
			t.Fatalf("EvaluateAggregateGate: %v", err)
		}
		if agg.Verdict != "PASS" {
			t.Fatalf("expected aggregate PASS, got %s (%v)", agg.Verdict, agg.FailureReasons)
		}
	})

	t.Run("aggregate_fails_on_upstream_failure_cancellation_or_skip", func(t *testing.T) {
		evDir := writeEvDir("ev-status", goodUnit, goodPG, goodSmoke)
		for _, badResult := range []string{"failure", "cancelled", "skipped"} {
			needs := `{"unit-job":{"result":"success"},"pg-job":{"result":"` + badResult + `"},"smoke-job":{"result":"success"}}`
			agg, err := EvaluateAggregateGate(AggregateOptions{
				ManifestPath:   manifestPath,
				NeedsJSON:      needs,
				EvidenceDir:    evDir,
				ExpectedCommit: commit,
			})
			if err != nil {
				t.Fatalf("EvaluateAggregateGate(%s): %v", badResult, err)
			}
			if agg.Verdict != "FAIL" {
				t.Fatalf("upstream result=%s MUST fail aggregate gate", badResult)
			}
		}
	})

	t.Run("aggregate_fails_on_missing_evidence_artifact", func(t *testing.T) {
		evDir := writeEvDir("ev-missing", goodUnit, goodPG) // smoke-job missing!
		agg, err := EvaluateAggregateGate(AggregateOptions{
			ManifestPath:   manifestPath,
			NeedsJSON:      allSuccessNeeds,
			EvidenceDir:    evDir,
			ExpectedCommit: commit,
		})
		if err != nil {
			t.Fatalf("EvaluateAggregateGate: %v", err)
		}
		if agg.Verdict != "FAIL" {
			t.Fatalf("missing required evidence artifact MUST fail aggregate gate")
		}
	})

	t.Run("aggregate_fails_on_incomplete_mandatory_test_in_evidence", func(t *testing.T) {
		tamperedPG := goodPG
		tamperedPG.MandatoryPassed = []string{"example/pg::TestPostgresCore"} // sub_priv removed!
		evDir := writeEvDir("ev-tampered", goodUnit, tamperedPG, goodSmoke)
		agg, err := EvaluateAggregateGate(AggregateOptions{
			ManifestPath:   manifestPath,
			NeedsJSON:      allSuccessNeeds,
			EvidenceDir:    evDir,
			ExpectedCommit: commit,
		})
		if err != nil {
			t.Fatalf("EvaluateAggregateGate: %v", err)
		}
		if agg.Verdict != "FAIL" {
			t.Fatalf("removed mandatory test in evidence artifact MUST fail aggregate gate")
		}
	})

	t.Run("aggregate_fails_on_commit_mismatch", func(t *testing.T) {
		staleSmoke := goodSmoke
		staleSmoke.SourceCommit = "2222222222222222222222222222222222222222"
		evDir := writeEvDir("ev-stale", goodUnit, goodPG, staleSmoke)
		agg, err := EvaluateAggregateGate(AggregateOptions{
			ManifestPath:   manifestPath,
			NeedsJSON:      allSuccessNeeds,
			EvidenceDir:    evDir,
			ExpectedCommit: commit,
		})
		if err != nil {
			t.Fatalf("EvaluateAggregateGate: %v", err)
		}
		if agg.Verdict != "FAIL" {
			t.Fatalf("mismatched source commit in evidence artifact MUST fail aggregate gate")
		}
	})

	// Also verify the repository's real ci/mandatory-tests.json loads cleanly.
	t.Run("real_repo_manifest_loads_and_validates", func(t *testing.T) {
		repoManifest := filepath.Join("..", "..", "ci", "mandatory-tests.json")
		m, err := loadManifest(repoManifest)
		if err != nil {
			t.Fatalf("load real ci/mandatory-tests.json: %v", err)
		}
		if len(m.RequiredCIJobs) != 8 {
			t.Fatalf("expected 8 required_ci_jobs, got %d", len(m.RequiredCIJobs))
		}
		for _, suiteID := range []string{"go-check", "go-race", "postgres-integration", "kafka-integration", "deployment-conformance"} {
			if sc, ok := m.Suites[suiteID]; !ok || len(sc.MandatoryTests) == 0 {
				t.Fatalf("missing or empty mandatory suite %q in real manifest", suiteID)
			}
		}
	})
}
