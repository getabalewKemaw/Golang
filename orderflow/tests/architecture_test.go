package tests

import (
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
)

// TestHexagonalDependencyBoundary enforces that internal/core never imports adapters, config,
// app wiring, HTTP transport, JSON codecs, or PostgreSQL drivers.
func TestHexagonalDependencyBoundary(t *testing.T) {
	forbiddenImports := []string{
		"orderflow/internal/adapters",
		"orderflow/internal/config",
		"orderflow/internal/app",
		"net/http",
		"encoding/json",
		"github.com/jackc/pgx",
	}

	coreRoot := filepath.Join("..", "internal", "core")
	fileSet := token.NewFileSet()

	err := filepath.WalkDir(coreRoot, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") {
			return nil
		}

		parsedFile, parseErr := parser.ParseFile(fileSet, path, nil, parser.ImportsOnly)
		if parseErr != nil {
			t.Fatalf("parse %s: %v", path, parseErr)
		}

		for _, importSpec := range parsedFile.Imports {
			importPath := strings.Trim(importSpec.Path.Value, `"`)
			for _, forbidden := range forbiddenImports {
				if strings.HasPrefix(importPath, forbidden) {
					t.Errorf("architecture boundary violation in %s: core must not import %q", path, importPath)
				}
			}
			// Domain specifically must not even import core/ports or core/application.
			normalizedPath := filepath.ToSlash(path)
			if strings.Contains(normalizedPath, "/internal/core/domain/") {
				if strings.HasPrefix(importPath, "orderflow/internal/core/ports") ||
					strings.HasPrefix(importPath, "orderflow/internal/core/application") {
					t.Errorf("domain boundary violation in %s: domain must not import %q", path, importPath)
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk internal/core failed: %v", err)
	}
}
