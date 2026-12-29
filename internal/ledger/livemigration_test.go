package ledger

import (
	"database/sql"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"shuttle/internal/config"
	"shuttle/internal/version"
)

// outdatedLiveLedger puts a schema-2 ledger at the default location of a home
// of the test's own.
func outdatedLiveLedger(t *testing.T) string {
	t.Helper()
	t.Setenv("HOME", t.TempDir())
	t.Setenv(config.EnvHome, "")
	path, err := config.LedgerPath()
	if err != nil {
		t.Fatal(err)
	}
	if err := EnsureHome(filepath.Dir(path)); err != nil {
		t.Fatal(err)
	}
	schemaTwo(t, path, "")
	return path
}

func schemaOnDisk(t *testing.T, path string) int {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var v int
	if err := db.QueryRow(`SELECT value FROM schema_meta WHERE key='schema_version'`).Scan(&v); err != nil {
		t.Fatal(err)
	}
	return v
}

func TestDevBuildRefusesToMigrateLiveLedger(t *testing.T) {
	path := outdatedLiveLedger(t)
	s, err := Open(path)
	if err == nil {
		s.Close()
		t.Fatalf("a dev build opened the default ledger and left it at schema %d, want a refusal at 2", schemaOnDisk(t, path))
	}
	if !errors.Is(err, ErrLiveMigration) || !strings.Contains(err.Error(), config.EnvHome+"=") {
		t.Fatalf("refusal = %q, want ErrLiveMigration saying how to use a scratch %s", err, config.EnvHome)
	}
	if v := schemaOnDisk(t, path); v != 2 {
		t.Fatalf("schema after the refusal = %d, want 2", v)
	}
}

// setBuild makes this process the build that ldflags would.
func setBuild(t *testing.T, current, liveMigration string) {
	t.Helper()
	originalCurrent, originalMigration := version.Current, version.LiveLedgerMigration
	t.Cleanup(func() { version.Current, version.LiveLedgerMigration = originalCurrent, originalMigration })
	version.Current, version.LiveLedgerMigration = current, liveMigration
}

func openAtCurrentSchema(t *testing.T, path string) {
	t.Helper()
	s, err := Open(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	s.Close()
	if v := schemaOnDisk(t, path); v != schemaVersion {
		t.Fatalf("schema = %d, want %d", v, schemaVersion)
	}
}

func TestReleaseBuildMigratesLiveLedger(t *testing.T) {
	path := outdatedLiveLedger(t)
	setBuild(t, "v1.2.3", "")
	openAtCurrentSchema(t, path)
}

func TestDevBuildOpensEveryOtherLedger(t *testing.T) {
	t.Run("a fresh default ledger, then the same one at a matching schema", func(t *testing.T) {
		t.Setenv("HOME", t.TempDir())
		t.Setenv(config.EnvHome, "")
		path, err := config.LedgerPath()
		if err != nil {
			t.Fatal(err)
		}
		openAtCurrentSchema(t, path)
		openAtCurrentSchema(t, path)
	})
	t.Run("an outdated ledger under another home, beside an outdated live one", func(t *testing.T) {
		live := outdatedLiveLedger(t)
		t.Setenv(config.EnvHome, t.TempDir())
		path, err := config.LedgerPath()
		if err != nil {
			t.Fatal(err)
		}
		schemaTwo(t, path, "")
		openAtCurrentSchema(t, path)
		if v := schemaOnDisk(t, live); v != 2 {
			t.Fatalf("live schema = %d, want 2", v)
		}
	})
}

// `make install` puts a dev build on a host on purpose, so what it builds
// migrates the live ledger, and what `make dev` builds does not. Each target's
// own build command is run, taken from `make -n` and pointed at a temporary
// output, so a flag that stops reaching the variable breaks this.
func TestOnlyMakeInstallBuildMigratesLiveLedger(t *testing.T) {
	const repoRoot = "../.."
	output := regexp.MustCompile(`-o \S+`)
	for _, tt := range []struct {
		target string
		want   int
	}{{"install", schemaVersion}, {"dev", 2}} {
		t.Run(tt.target, func(t *testing.T) {
			dir := t.TempDir()
			show := exec.Command("make", "-n", tt.target, "HOME="+dir)
			show.Dir = repoRoot
			recipe, err := show.Output()
			if err != nil {
				t.Fatalf("make -n %s: %v", tt.target, err)
			}
			var build string
			for line := range strings.Lines(string(recipe)) {
				if strings.HasPrefix(line, "go build ") {
					build = line
				}
			}
			if !output.MatchString(build) {
				t.Fatalf("make %s has no go build with an output path:\n%s", tt.target, recipe)
			}
			bin := filepath.Join(dir, "shuttle")
			compile := exec.Command("sh", "-c", output.ReplaceAllLiteralString(build, "-o '"+bin+"'"))
			compile.Dir = repoRoot
			if out, err := compile.CombinedOutput(); err != nil {
				t.Fatalf("%s: %v\n%s", build, err, out)
			}

			path := outdatedLiveLedger(t)
			runs := exec.Command(bin, "runs")
			runs.Env = os.Environ()
			out, err := runs.CombinedOutput()
			if migrated := tt.want == schemaVersion; (err == nil) != migrated {
				t.Fatalf("shuttle runs: %v\n%s", err, out)
			}
			if v := schemaOnDisk(t, path); v != tt.want {
				t.Fatalf("schema = %d, want %d\n%s", v, tt.want, out)
			}
		})
	}
}
