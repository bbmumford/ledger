/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package ledger

import (
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// whisperImports lists every .go file under root (tests included) that
// imports the retired whisper module, as "file: import path".
func whisperImports(t *testing.T, root string) []string {
	t.Helper()
	fset := token.NewFileSet()
	var offenders []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			name := d.Name()
			if path != root && (name == "vendor" || name == "testdata" || strings.HasPrefix(name, ".")) {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") {
			return nil
		}
		f, err := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
		if err != nil {
			return err
		}
		for _, imp := range f.Imports {
			p, _ := strconv.Unquote(imp.Path.Value)
			if p == "github.com/bbmumford/whisper" || strings.HasPrefix(p, "github.com/bbmumford/whisper/") {
				rel, _ := filepath.Rel(root, path)
				offenders = append(offenders, rel+": "+p)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return offenders
}

// ledger's state-store adapter implements swarm's gossip ports; a file
// importing the retired whisper module would pull it back into every build of
// ledger.
func TestNoFileImportsTheRetiredWhisperModule(t *testing.T) {
	if got := whisperImports(t, "."); len(got) > 0 {
		t.Fatalf("%d imports of the retired whisper module:\n%s", len(got), strings.Join(got, "\n"))
	}
}

// The walk finds an import in a nested package, so a clean result above is a
// measurement of the tree, not of an empty walk.
func TestTheWhisperGuardFindsAPlantedImport(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "a", "b"), 0o755); err != nil {
		t.Fatal(err)
	}
	src := "package b\n\nimport _ \"github.com/bbmumford/whisper/pb\"\n"
	if err := os.WriteFile(filepath.Join(dir, "a", "b", "x.go"), []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	got := whisperImports(t, dir)
	if len(got) != 1 || got[0] != filepath.Join("a", "b", "x.go")+": github.com/bbmumford/whisper/pb" {
		t.Fatalf("guard found %v, want the planted import", got)
	}
}
