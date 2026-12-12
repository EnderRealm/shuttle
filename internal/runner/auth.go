package runner

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"shuttle/internal/agentdef"
	"shuttle/internal/failure"
	"shuttle/internal/runtime/claude"
	"shuttle/internal/sandbox"
)

// AuthTick is scoped to a single daemon tick. Construct one for each tick and
// share it across that tick's claimed runs; no claim means no authentication
// call. Manual runs use their own instance. Local checks always precede spend.
type AuthTick struct {
	mu      sync.Mutex
	results map[string]authResult
}

type authResult struct {
	err error
}

// Check checks the agent's requirements, then probes each runtime credential
// once in this tick. A rejected credential is an auth-class failure so the
// caller's normal failure policy pauses every affected agent immediately.
func (t *AuthTick) Check(ctx context.Context, p Preflight, def *agentdef.Definition, runDir string) ([]string, error) {
	names, err := p.Check(ctx, def, runDir)
	if err != nil {
		return names, err
	}
	names = append(names, "auth")
	t.mu.Lock()
	defer t.mu.Unlock()
	// Keyed on the credential the probe reads, so an api_key agent and a
	// subscription agent in one tick each probe their own.
	_, item := credential(p.Config, def.Manifest.Runtime.Auth)
	key := p.Config.Paths.ClaudeBin + "\x00" + def.Manifest.Runtime.Auth + "\x00" + item
	if result, ok := t.results[key]; ok {
		return names, result.err
	}
	probed, err := p.auth(ctx, def, runDir)
	if probed {
		if t.results == nil {
			t.results = map[string]authResult{}
		}
		t.results[key] = authResult{err: err}
	}
	return names, err
}

// The bool reports a shared probe outcome. Setup and evidence-write failures
// belong to this run directory and must not poison another agent's credential.
func (p Preflight) auth(ctx context.Context, def *agentdef.Definition, runDir string) (bool, error) {
	fail := func(class string, err error) (bool, error) {
		return false, &CheckError{Name: "auth", Class: class, Err: err}
	}
	_, item := credential(p.Config, def.Manifest.Runtime.Auth)
	secret, err := p.key(item)
	if err != nil {
		return fail(failure.Preflight, err)
	}
	// Reuse the checked run directory: a nested directory can exceed srt's
	// socket limit even when the local preflight accepted its parent.
	dir := runDir
	var launcher []string
	if !p.UnsafeNoSandbox {
		so := p.sandbox(def, dir)
		if _, err := sandbox.WriteProfile(so); err != nil {
			return fail(failure.Preflight, err)
		}
		launcher, err = sandbox.Launcher(so)
		if err != nil {
			return fail(failure.Preflight, err)
		}
	}
	transcript, err := os.OpenFile(filepath.Join(dir, "auth-transcript.ndjson"), os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return fail(failure.Preflight, err)
	}
	defer transcript.Close()
	stderr, err := os.OpenFile(filepath.Join(dir, "auth-stderr.log"), os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return fail(failure.Preflight, err)
	}
	defer stderr.Close()
	o, err := claude.Run(ctx, claude.Options{
		Bin: p.Config.Paths.ClaudeBin, Launcher: launcher, RunDir: dir,
		Auth: def.Manifest.Runtime.Auth, Model: "haiku", MaxTurns: 1, MaxBudgetUSD: 0.05,
		Tools: []string{"Read"}, TimeoutSeconds: 60, Credential: secret, Prompt: "ping",
		PATH: p.PATH, HomeDir: p.HomeDir, Timezone: "UTC",
	}, transcript, stderr)
	if err != nil {
		return fail(failure.Preflight, err)
	}
	if o.TranscriptErr != nil {
		return fail(failure.Preflight, o.TranscriptErr)
	}
	if o.StderrErr != nil {
		return fail(failure.Preflight, o.StderrErr)
	}
	if o.Class != "" {
		class := failure.Preflight
		if o.Class == failure.Auth {
			class = failure.Auth
		}
		return ctx.Err() == nil, &CheckError{Name: "auth", Class: class, Err: fmt.Errorf("%s: %s", o.Class, o.Detail)}
	}
	return true, nil
}
