//go:build cosmo || darwin || linux || windows

package ipc

import (
	"go/ast"
	"go/build"
	"go/parser"
	"go/token"
	"go/types"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/wow-look-at-my/go-containers/set"
)

// go-toolchain compiles this package for cosmo only. A consumer compiles it
// for its own host, and a file every host builds must name nothing that one
// host alone declares.
func TestSharedFilesNameNoDeclarationOfOneHost(t *testing.T) {
	declared := declaredAnywhere(t)
	for _, goos := range []string{"windows", "linux", "darwin"} {
		for _, problem := range missingDeclarations(t, goos, declared) {
			assert.Fail(t, "a file built for "+goos+" names a declaration that "+goos+" does not have", problem)
		}
	}
}

// The check reports a field and a name that another host declares.
func TestMissingDeclarationsAreFound(t *testing.T) {
	const shared = "package p\n\nfunc use(e *impl) int { return e.onlyUnix + onlyUnixConst }\n"
	const here = "package p\n\ntype impl struct{ here int }\n"
	fset := token.NewFileSet()
	var files []*ast.File
	for name, src := range map[string]string{"shared.go": shared, "here.go": here} {
		file, err := parser.ParseFile(fset, name, src, 0)
		require.NoError(t, err)
		files = append(files, file)
	}
	problems := typeCheckProblems(fset, files, set.Of("onlyUnixConst"))
	require.Len(t, problems, 2, "problems: %q", problems)
	joined := strings.Join(problems, "\n")
	assert.Contains(t, joined, "has no field or method onlyUnix")
	assert.Contains(t, joined, "undefined: onlyUnixConst")
}

// declaredAnywhere answers each package-level name that a file of this
// directory declares, for any host.
func declaredAnywhere(t *testing.T) set.Set[string] {
	t.Helper()
	names := set.New[string]()
	sources, err := filepath.Glob("*.go")
	require.NoError(t, err)
	fset := token.NewFileSet()
	for _, source := range sources {
		file, err := parser.ParseFile(fset, source, nil, parser.SkipObjectResolution)
		require.NoError(t, err)
		for _, decl := range file.Decls {
			switch decl := decl.(type) {
			case *ast.FuncDecl:
				if decl.Recv == nil {
					names.Add(decl.Name.Name)
				}
			case *ast.GenDecl:
				for _, spec := range decl.Specs {
					switch spec := spec.(type) {
					case *ast.TypeSpec:
						names.Add(spec.Name.Name)
					case *ast.ValueSpec:
						for _, name := range spec.Names {
							names.Add(name.Name)
						}
					}
				}
			}
		}
	}
	return names
}

// missingDeclarations type-checks the files that a build for goos selects,
// tests included.
func missingDeclarations(t *testing.T, goos string, declared set.Set[string]) []string {
	t.Helper()
	ctx := build.Default
	ctx.GOOS, ctx.GOARCH, ctx.CgoEnabled = goos, "amd64", false
	pkg, err := ctx.ImportDir(".", 0)
	require.NoError(t, err)
	fset := token.NewFileSet()
	var files []*ast.File
	for _, name := range append(append([]string{}, pkg.GoFiles...), pkg.TestGoFiles...) {
		file, err := parser.ParseFile(fset, name, nil, 0)
		require.NoError(t, err)
		files = append(files, file)
	}
	require.NotEmpty(t, files, "a build for %s selects no file", goos)
	return typeCheckProblems(fset, files, declared)
}

// undefinedName matches the error for a name that nothing in scope declares.
var undefinedName = regexp.MustCompile(`undefined: (\w+)$`)

// typeCheckProblems type-checks the files with every import empty. It answers
// the errors about this package's own declarations: a field or a method that
// a type lacks. A missing name that some file of the directory declares.
func typeCheckProblems(fset *token.FileSet, files []*ast.File, declared set.Set[string]) []string {
	var problems []string
	config := types.Config{
		Importer: emptyImporter{},
		Error: func(err error) {
			text := err.Error()
			name := undefinedName.FindStringSubmatch(text)
			if strings.Contains(text, "has no field or method") || (name != nil && declared.Contains(name[1])) {
				problems = append(problems, text)
			}
		},
	}
	config.Check("ipc", fset, files, nil)
	return problems
}

// emptyImporter answers a package with no declarations for each import.
type emptyImporter struct{}

func (emptyImporter) Import(path string) (*types.Package, error) {
	pkg := types.NewPackage(path, filepath.Base(path))
	pkg.MarkComplete()
	return pkg, nil
}
