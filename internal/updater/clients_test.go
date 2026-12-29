package updater

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"shuttle/internal/gitenv"
	"shuttle/internal/ledger"
)

const clientManifest = `{"min_worker_version":"0.2.0","min_client_build":200}`

// needsClient publishes the host's release with a minimum client build.
func (h *host) needsClient() {
	h.t.Helper()
	h.source.publish(newTag, archive(h.t, tarEntry{binaryName, versionScript(newTag)}), clientManifest)
}

func (h *host) client(device, name, build string) {
	h.t.Helper()
	if err := h.store.RecordWeftClient(ledger.WeftClientReport{
		Device: device, Name: name, Platform: "macOS", Build: build, IP: "100.64.0.2",
	}); err != nil {
		h.t.Fatal(err)
	}
}

func (h *host) waiting() *ledger.WaitingRelease {
	h.t.Helper()
	waiting, err := Waiting(h.store, oldVersion)
	if err != nil {
		h.t.Fatal(err)
	}
	return waiting
}

// wantHeld is a poll that a client holds: nothing paused, installed or
// downloaded past the manifest.
func (h *host) wantHeld() {
	h.t.Helper()
	if err := h.u.Tick(context.Background()); err != nil {
		h.t.Fatalf("tick: %v\n%s", err, h.log())
	}
	h.wantOldBinary()
	h.wantUndisturbed()
	h.wantNoTarball()
	if w := h.waiting(); w == nil || w.Release != newTag || w.MinClientBuild == nil || *w.MinClientBuild != 200 || w.MinWorkerVersion != "0.2.0" {
		h.t.Fatalf("waiting = %+v", w)
	}
}

func TestUpdateHeldForOldClient(t *testing.T) {
	for _, tc := range []struct{ name, build, want string }{
		{"an old build", "199", "build 199"},
		{"a build that compares higher as text", "99", "build 99"},
		{"an unknown build", "", "build unknown"},
		{"a dev build", "dev", "build dev"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHost(t)
			h.needsClient()
			h.client("phone-1", "iPhone", "200")
			h.client("mac-1", "Steve’s MacBook", tc.build)
			h.wantHeld()
			h.wantLog(newTag + ` is held by client "Steve’s MacBook" (mac-1): ` + tc.want + ", needs 200 or newer")
			if strings.Contains(h.log(), "phone-1") {
				t.Fatalf("named a client that meets the minimum:\n%s", h.log())
			}
		})
	}

	t.Run("every client holding it is named", func(t *testing.T) {
		h := newHost(t)
		h.needsClient()
		h.client("mac-1", "Laptop", "142")
		h.client("mac-2", "Studio", "")
		h.wantHeld()
		h.wantLog(`"Laptop" (mac-1): build 142, needs 200 or newer`)
		h.wantLog(`"Studio" (mac-2): build unknown, needs 200 or newer`)
	})

	// loggedOnce fails unless the attempt named the late client exactly once.
	loggedOnce := func(t *testing.T, h *host) {
		t.Helper()
		if got := strings.Count(h.log(), `"Laptop" (mac-1): build 142, needs 200 or newer`); got != 1 {
			t.Fatalf("named the client %d times:\n%s", got, h.log())
		}
	}

	t.Run("one that first connects during the download pauses nothing", func(t *testing.T) {
		h := newHost(t)
		h.needsClient()
		h.source.onDownload = func(name string) {
			if name == assetName(newTag) {
				h.client("mac-1", "Laptop", "142")
			}
		}
		if err := h.u.Tick(context.Background()); err != nil {
			t.Fatalf("tick: %v\n%s", err, h.log())
		}
		if !slices.Contains(h.source.downloads, assetName(newTag)) {
			t.Fatal("the client never connected: no tarball was downloaded")
		}
		h.wantOldBinary()
		h.wantUndisturbed()
		loggedOnce(t, h)
	})

	t.Run("one that first connects during the drain ends the attempt at once", func(t *testing.T) {
		h := newHost(t)
		h.u.DrainBound = time.Minute
		h.needsClient()
		// Never completed: the attempt must not wait for it.
		pid, _ := process(t)
		h.scheduled("daily", pid)
		done := make(chan error, 1)
		go func() { done <- h.u.Tick(context.Background()) }()
		waitUntil(t, "the update pause", func() bool { return h.agent().Paused })
		h.client("mac-1", "Laptop", "142")
		select {
		case err := <-done:
			if err == nil || !strings.Contains(err.Error(), "waits until each client") {
				t.Fatalf("tick = %v\n%s", err, h.log())
			}
		case <-time.After(5 * time.Second):
			t.Fatal("the attempt kept holding dispatch for a client")
		}
		h.wantOldBinary()
		h.wantDispatchOpen()
		loggedOnce(t, h)
	})

	t.Run("one that first connects after the drain", func(t *testing.T) {
		h := newHost(t)
		h.needsClient()
		original := beforeInstall
		t.Cleanup(func() { beforeInstall = original })
		beforeInstall = func() { h.client("mac-1", "Laptop", "142") }
		if err := h.u.Tick(context.Background()); err == nil || !strings.Contains(err.Error(), "waits until each client") {
			t.Fatalf("tick = %v\n%s", err, h.log())
		}
		h.wantOldBinary()
		h.wantDispatchOpen()
		loggedOnce(t, h)
		if got := h.daemon.restarted(); len(got) != 0 {
			t.Fatalf("restarted: %v", got)
		}
	})

	t.Run("a release with no minimum installs over an old client", func(t *testing.T) {
		h := newHost(t)
		h.client("mac-1", "Laptop", "142")
		h.client("mac-2", "Studio", "")
		if err := h.u.Tick(context.Background()); err != nil {
			t.Fatalf("tick: %v\n%s", err, h.log())
		}
		h.wantNewBinary()
		h.wantDispatchOpen()
	})
}

func TestHeldUpdateInstallsOnceClientsMeetMinimum(t *testing.T) {
	h := newHost(t)
	h.needsClient()
	h.client("mac-1", "Laptop", "142")
	h.client("mac-2", "Studio", "")
	h.wantHeld()

	h.client("mac-1", "Laptop", "200")
	h.wantHeld()

	if err := h.store.ForgetWeftClient("mac-2"); err != nil {
		t.Fatal(err)
	}
	if err := h.u.Tick(context.Background()); err != nil {
		t.Fatalf("tick: %v\n%s", err, h.log())
	}
	h.wantNewBinary()
	h.wantDispatchOpen()
	if w := h.waiting(); w != nil {
		t.Fatalf("waiting after the install = %+v", w)
	}
}

func TestWaitingRelease(t *testing.T) {
	t.Run("one refused for its worker is waiting", func(t *testing.T) {
		h := newHost(t)
		h.source.publish(newTag, nil, `{"min_worker_version":"0.3.0"}`)
		if err := h.u.Tick(context.Background()); err == nil {
			t.Fatal("tick installed over an old worker")
		}
		h.wantNoTarball()
		if w := h.waiting(); w == nil || w.Release != newTag || w.MinClientBuild != nil || w.MinWorkerVersion != "0.3.0" {
			t.Fatalf("waiting = %+v", w)
		}
	})

	t.Run("one skipped for a pause is waiting until the host is up to date", func(t *testing.T) {
		h := newHost(t)
		if err := h.store.Pause(ledger.WeftAgent); err != nil {
			t.Fatal(err)
		}
		if err := h.u.Tick(context.Background()); err != nil {
			t.Fatal(err)
		}
		if w := h.waiting(); w == nil || w.Release != newTag {
			t.Fatalf("waiting = %+v", w)
		}
		// Installed by hand: not waiting for the build that replaced it, before
		// the updater has polled again and after.
		if w, err := Waiting(h.store, newTag); w != nil || err != nil {
			t.Fatalf("waiting for %s itself = %+v/%v", newTag, w, err)
		}
		h.u.Current = newTag
		if err := h.u.Tick(context.Background()); err != nil {
			t.Fatal(err)
		}
		if w := h.waiting(); w != nil {
			t.Fatalf("waiting once up to date = %+v", w)
		}
	})
}

// The script the release workflow runs, over a temporary tree holding the
// tracked manifest, writes one this updater reads.
func TestReleaseManifestScript(t *testing.T) {
	root := t.TempDir()
	for _, name := range []string{"scripts/release-manifest.sh", "release/manifest.json"} {
		data, err := os.ReadFile(filepath.Join("..", "..", name))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(root, filepath.Dir(name)), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, name), data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	run := func(name string, args ...string) (string, error) {
		cmd := exec.Command(name, args...)
		cmd.Env = gitenv.Env()
		out, err := cmd.Output()
		return strings.TrimSpace(string(out)), err
	}
	weft := filepath.Join(root, "weft")
	git := func(args ...string) {
		t.Helper()
		if out, err := run("git", args...); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	git("init", "-q", weft)
	const commits = 3
	for i := range commits {
		git("-C", weft, "-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false",
			"commit", "-q", "--allow-empty", "-m", strconv.Itoa(i))
	}
	script := filepath.Join(root, "scripts", "release-manifest.sh")
	generated := filepath.Join(root, "release", "generated", manifestAsset)

	if out, err := run("sh", script, weft); err != nil || out != strconv.Itoa(commits) {
		t.Fatalf("script = %q/%v, want the commit count", out, err)
	}
	data, err := os.ReadFile(generated)
	if err != nil {
		t.Fatal(err)
	}
	if needs, err := ParseManifest(data); err != nil || needs.Client == nil || *needs.Client != commits || needs.Worker == "" {
		t.Fatalf("generated manifest %s = %+v/%v", data, needs, err)
	}

	tracked := filepath.Join(root, "release", "manifest.json")
	good, err := os.ReadFile(tracked)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tracked, []byte("not json"), 0o644); err != nil {
		t.Fatal(err)
	}
	if out, err := run("sh", script, weft); err == nil {
		t.Fatalf("a manifest jq cannot read gave %q", out)
	}
	if _, err := os.Stat(generated); !os.IsNotExist(err) {
		t.Fatalf("a failed jq left a manifest to publish: %v", err)
	}
	if err := os.WriteFile(tracked, good, 0o644); err != nil {
		t.Fatal(err)
	}

	// The checkout action's default depth counts 1.
	shallow := filepath.Join(root, "shallow")
	git("clone", "-q", "--depth", "1", "file://"+weft, shallow)
	if out, err := run("sh", script, shallow); err == nil {
		t.Fatalf("a shallow checkout counted %q", out)
	}
	if _, err := os.Stat(generated); !os.IsNotExist(err) {
		t.Fatalf("a failed run left a manifest to publish: %v", err)
	}
}
