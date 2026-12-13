package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRepositoryKnowledge(t *testing.T) {
	root := filepath.Join("..", "..")
	if errs := validate(root); len(errs) > 0 {
		t.Fatal(strings.Join(errs, "\n"))
	}
}

func TestRejectBrokenRepository(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "CLAUDE.md"), []byte("duplicated instructions"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "README.md"), []byte("[missing](absent.md)\n"), 0600); err != nil {
		t.Fatal(err)
	}
	errs := strings.Join(validate(root), "\n")
	for _, want := range []string{"thin @AGENTS.md import", "broken link absent.md", "component index"} {
		if !strings.Contains(errs, want) {
			t.Errorf("missing finding %q in %s", want, errs)
		}
	}
}
