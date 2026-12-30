package cmd

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const wireLogImportPath = "github.com/Netcracker/qubership-profiler-agent/libs/wire/log"

type missingDefaultLevel struct {
	file string
	line int
	fn   string
}

// findMissingDefaultLevels parses src (or the file at path when src is nil)
// and reports every top-level function that calls wire/log's SetLevelString
// without also calling SetDefaultLevel. It returns the count of functions that
// called SetLevelString alongside any missing-default findings.
func findMissingDefaultLevels(path string, src any) (int, []missingDefaultLevel, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path, src, 0)
	if err != nil {
		return 0, nil, err
	}

	var logPkgName string
	for _, imp := range file.Imports {
		importPath, err := strconv.Unquote(imp.Path.Value)
		if err != nil || importPath != wireLogImportPath {
			continue
		}
		if imp.Name != nil {
			logPkgName = imp.Name.Name
		} else {
			logPkgName = "log"
		}
		break
	}
	if logPkgName == "" || logPkgName == "_" || logPkgName == "." {
		return 0, nil, nil
	}

	var found int
	var missing []missingDefaultLevel
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Body == nil {
			continue
		}
		var setLevelLine int
		hasDefault := false
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			ident, ok := sel.X.(*ast.Ident)
			if !ok || ident.Name != logPkgName {
				return true
			}
			switch sel.Sel.Name {
			case "SetLevelString":
				if setLevelLine == 0 {
					setLevelLine = fset.Position(call.Pos()).Line
				}
			case "SetDefaultLevel":
				hasDefault = true
			}
			return true
		})
		if setLevelLine > 0 {
			found++
			if !hasDefault {
				missing = append(missing, missingDefaultLevel{
					file: path,
					line: setLevelLine,
					fn:   fn.Name.Name,
				})
			}
		}
	}
	return found, missing, nil
}

// Every command entry point that configures logging through log.SetLevelString
// must also call log.SetDefaultLevel so HTTP servers without BaseContext and
// bare context.Background() calls honor the configured level.
func TestCommandsSetDefaultLogLevel(t *testing.T) {
	repoRoot := filepath.Join("..", "..", "..")
	totalFound := 0

	for _, dir := range []string{"apps", "tools"} {
		root := filepath.Join(repoRoot, dir)
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if d.IsDir() {
				if d.Name() == "node_modules" || d.Name() == ".git" {
					return filepath.SkipDir
				}
				return nil
			}
			if !strings.HasSuffix(d.Name(), ".go") || strings.HasSuffix(d.Name(), "_test.go") {
				return nil
			}
			found, missing, err := findMissingDefaultLevels(path, nil)
			if err != nil {
				return err
			}
			totalFound += found
			rel, relErr := filepath.Rel(repoRoot, path)
			if relErr != nil {
				rel = path
			}
			for _, m := range missing {
				t.Errorf("%s:%d: %s calls log.SetLevelString without log.SetDefaultLevel", rel, m.line, m.fn)
			}
			return nil
		})
		require.NoError(t, err, "walk %s", dir)
	}

	assert.Positive(t, totalFound, "expected at least one command calling log.SetLevelString")
}

func TestFindMissingDefaultLevelsDistinguishesPairedAndUnpairedCalls(t *testing.T) {
	t.Run("unpaired SetLevelString is reported", func(t *testing.T) {
		src := `package p
import "github.com/Netcracker/qubership-profiler-agent/libs/wire/log"
func run() {
	ctx, _ := log.SetLevelString(nil, "error")
	_ = ctx
}
`
		found, missing, err := findMissingDefaultLevels("unpaired.go", src)
		require.NoError(t, err)
		assert.Equal(t, 1, found)
		require.Len(t, missing, 1)
		assert.Equal(t, "run", missing[0].fn)
	})

	t.Run("paired SetLevelString and SetDefaultLevel passes", func(t *testing.T) {
		src := `package p
import "github.com/Netcracker/qubership-profiler-agent/libs/wire/log"
func run() {
	ctx, _ := log.SetLevelString(nil, "error")
	log.SetDefaultLevel(log.GetLevel(ctx))
}
`
		found, missing, err := findMissingDefaultLevels("paired.go", src)
		require.NoError(t, err)
		assert.Equal(t, 1, found)
		assert.Empty(t, missing)
	})

	t.Run("unrelated log package is ignored", func(t *testing.T) {
		src := `package p
import "example.com/other/log"
func run() {
	log.SetLevelString(nil, "error")
}
`
		found, missing, err := findMissingDefaultLevels("other.go", src)
		require.NoError(t, err)
		assert.Equal(t, 0, found)
		assert.Empty(t, missing)
	})
}
