package cmd

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"shuttle/internal/config"
	"shuttle/internal/ledger"
	"shuttle/internal/sandbox"
	"shuttle/internal/updater"
	"shuttle/internal/weftfixtures"
	"shuttle/internal/weftremote"
)

const bindToken = "secret-token"

// bindStudio is a host serving weft-service/v2 over the config.json and ledger
// `shuttle weft bind` edits, with the route's bind wired as the daemon wires
// it and a tk config registering:
//   - loom, bound in config.json;
//   - nextboard, unbound, its tk path a git checkout with an origin;
//   - noorigin, unbound, its tk path a git checkout with none;
//   - elsewhere, unbound, its tk path's origin naming another project.
type bindStudio struct {
	*weftHost
	t        *testing.T
	body     string
	tkConfig string
	code     string
	service  *weftremote.Service
	logs     *syncBuffer
	// spawned is the project of each restart handed to the helper.
	spawned []string
	// duringSpawn runs inside the stand-in helper spawn.
	duringSpawn func()
}

func newBindStudio(t *testing.T) *bindStudio {
	t.Helper()
	root := t.TempDir()
	s := &bindStudio{t: t, tkConfig: filepath.Join(root, ".ticket", "config.yaml"), code: filepath.Join(root, "code"), logs: &syncBuffer{}}
	central := filepath.Join(root, "tickets-store")
	for _, dir := range []string{filepath.Dir(s.tkConfig), filepath.Join(central, "tickets")} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	s.gitCheckout("loom", "https://github.com/EnderRealm/loom.git")
	s.gitCheckout("nextboard", "https://github.com/steve/nextboard.git")
	s.gitCheckout("noorigin", "")
	s.gitCheckout("elsewhere", "https://github.com/steve/nextboard.git")
	var tk strings.Builder
	tk.WriteString("central_root: " + central + "\nprojects:\n")
	for _, name := range []string{"elsewhere", "loom", "nextboard", "noorigin"} {
		tk.WriteString("  " + name + ":\n    path: " + filepath.Join(s.code, name) + "\n")
	}
	if err := os.WriteFile(s.tkConfig, []byte(tk.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	s.body = strings.Replace(hostedConfig, `  "observers": {}`, `  "paths": {
    "tk_config": "`+s.tkConfig+`"
  },
  "observers": {}`, 1)
	s.weftHost = newWeftHost(t, s.body)
	spawn, delay := spawnBindRestart, bindRestartDelay
	t.Cleanup(func() { spawnBindRestart, bindRestartDelay = spawn, delay })
	bindRestartDelay = 0
	spawnBindRestart = func(binary, project string, lock *os.File) error {
		s.spawned = append(s.spawned, project)
		if binary == "" || lock == nil {
			t.Errorf("the helper was handed binary %q and lock %v", binary, lock)
		}
		if s.duringSpawn != nil {
			s.duringSpawn()
		}
		return nil
	}
	s.service = s.newService(nil)
	return s
}

// gitCheckout makes name's tk path, a git checkout whose origin is origin,
// none where origin is "".
func (s *bindStudio) gitCheckout(name, origin string) {
	s.t.Helper()
	dir := filepath.Join(s.code, name)
	git := func(args ...string) {
		if out, err := exec.Command("git", append([]string{"-C", dir}, args...)...).CombinedOutput(); err != nil {
			s.t.Fatalf("git %v: %v: %s", args, err, out)
		}
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		s.t.Fatal(err)
	}
	git("init", "-q")
	if origin != "" {
		git("remote", "add", "origin", origin)
	}
}

// newService is a daemon's service over config.json as it stands, the
// settings the loader does not hold to the operator's host filled in. rebind
// re-points bindings, standing in for a clone into the shared root, which a
// test does not write.
func (s *bindStudio) newService(rebind map[string]string) *weftremote.Service {
	s.t.Helper()
	cfg, err := config.Load()
	if err != nil {
		s.t.Fatal(err)
	}
	for name, path := range rebind {
		cfg.Weft.Repositories[name] = path
	}
	cfg.Weft.WorkerBin, cfg.Weft.Root, cfg.Weft.AgentUsers = "/usr/bin/true", filepath.Join(s.t.TempDir(), "weft"), []string{"weftagent1"}
	store, err := openLedger()
	if err != nil {
		s.t.Fatal(err)
	}
	s.t.Cleanup(func() { store.Close() })
	home, err := config.Home()
	if err != nil {
		s.t.Fatal(err)
	}
	service, err := weftremote.New(cfg, store, bindToken, home, log.New(s.logs, "", 0))
	if err != nil {
		s.t.Fatal(err)
	}
	service.SetBinder(routeBind)
	return service
}

func (s *bindStudio) send(service *weftremote.Service, method, path, key, body string) (*httptest.ResponseRecorder, map[string]any) {
	s.t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+bindToken)
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	rec := httptest.NewRecorder()
	service.ServeHTTP(rec, req)
	var doc map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
		s.t.Fatalf("%s %s = %d %q: %v", method, path, rec.Code, rec.Body.String(), err)
	}
	return rec, doc
}

func (s *bindStudio) bind(service *weftremote.Service, project, key string) (*httptest.ResponseRecorder, map[string]any) {
	s.t.Helper()
	return s.send(service, http.MethodPost, "/v2/projects/"+project+"/bind", key, string(bindFixture(s.t, "project-bind-request.json")))
}

// projects is GET /v2/projects from service, by project.
func (s *bindStudio) projects(service *weftremote.Service) map[string]map[string]any {
	s.t.Helper()
	rec, doc := s.send(service, http.MethodGet, "/v2/projects", "", "")
	if rec.Code != http.StatusOK {
		s.t.Fatalf("GET /v2/projects = %d %v", rec.Code, doc)
	}
	out := map[string]map[string]any{}
	for _, p := range doc["projects"].([]any) {
		p := p.(map[string]any)
		out[p["project"].(string)] = p
	}
	return out
}

func bindFixture(t *testing.T, name string) []byte {
	t.Helper()
	doc, err := os.ReadFile(filepath.Join(weftfixtures.Dir(t, "."), name))
	if err != nil {
		t.Fatal(err)
	}
	return doc
}

// requireShape fails unless got has the fixture's keys at every level, with
// values of the same JSON kinds.
func requireShape(t *testing.T, what string, got, want any) {
	t.Helper()
	switch want := want.(type) {
	case map[string]any:
		got, ok := got.(map[string]any)
		if !ok {
			t.Errorf("%s = %v, the fixture has an object", what, got)
			return
		}
		keys := func(m map[string]any) []string {
			k := make([]string, 0, len(m))
			for key := range m {
				k = append(k, key)
			}
			slices.Sort(k)
			return k
		}
		if !slices.Equal(keys(got), keys(want)) {
			t.Errorf("%s keys = %v, the fixture has %v", what, keys(got), keys(want))
			return
		}
		for key := range want {
			requireShape(t, what+"."+key, got[key], want[key])
		}
	default:
		if jsonKind(got) != jsonKind(want) {
			t.Errorf("%s = %v, the fixture has %v", what, got, want)
		}
	}
}

func jsonKind(v any) string {
	switch v.(type) {
	case nil:
		return "null"
	case string:
		return "string"
	case float64:
		return "number"
	case bool:
		return "bool"
	case []any:
		return "array"
	}
	return "object"
}

// requireLockFree fails unless the updater's lock can be taken: whatever the
// route did, it left the lock to nobody.
func requireLockFree(t *testing.T) {
	t.Helper()
	home, err := config.Home()
	if err != nil {
		t.Fatal(err)
	}
	unlock, held, err := updater.Lock(home)
	if err != nil || !held {
		t.Fatalf("the updater's lock is still held (err %v)", err)
	}
	unlock()
}

func TestBindRouteBindsAnUnboundProjectAcrossTheRestart(t *testing.T) {
	s := newBindStudio(t)
	before := s.projects(s.service)["nextboard"]
	if before["state"] != "unavailable" || before["reason"].(map[string]any)["code"] != "no_binding" {
		t.Fatalf("nextboard before the bind = %v", before)
	}
	home, err := config.Home()
	if err != nil {
		t.Fatal(err)
	}
	s.duringSpawn = func() {
		// The lock and the hold are the helper's to carry across the restart.
		if _, held, err := updater.Lock(home); err != nil || held {
			t.Errorf("the updater's lock is free while the restart is handed off (err %v)", err)
		}
		store, err := openLedger()
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		agent, err := store.Agent(ledger.WeftAgent)
		if err != nil {
			t.Fatal(err)
		}
		if barrier, err := store.RestartBarrier(); err != nil || !barrier || agent.PausedReason.String != ledger.PauseUpdate {
			t.Errorf("the hold is not up as the restart is handed off: barrier=%t (err %v), %s pause %q", barrier, err, ledger.WeftAgent, agent.PausedReason.String)
		}
	}

	rec, doc := s.bind(s.service, "nextboard", "bind-1")
	if rec.Code != http.StatusAccepted {
		t.Fatalf("bind = %d %v\n%s", rec.Code, doc, s.logs.String())
	}
	var fixture map[string]any
	if err := json.Unmarshal(bindFixture(t, "project-bind-response.json"), &fixture); err != nil {
		t.Fatal(err)
	}
	requireShape(t, "response", doc, fixture)
	checkout := filepath.Join(config.HostedRepositoriesRoot, "nextboard")
	bound := doc["bind"].(map[string]any)
	for key, want := range map[string]any{
		"project": "nextboard", "origin": "https://github.com/steve/nextboard.git", "repository": checkout,
		"repository_id": sandbox.RepositoryID(checkout), "restart": "pending",
	} {
		if bound[key] != want {
			t.Errorf("bind.%s = %v, want %v", key, bound[key], want)
		}
	}
	want := strings.Replace(s.body, `"loom": "/Users/Shared/weft/repos/loom"`,
		`"loom": "/Users/Shared/weft/repos/loom",
      "nextboard": "/Users/Shared/weft/repos/nextboard"`, 1)
	if got := readConfigFile(t); got != want {
		t.Errorf("config.json is:\n%s\nwant:\n%s", got, want)
	}
	requireBackup(t, s.body)
	if len(s.provisioned) != 1 || s.provisioned[0] != "https://github.com/steve/nextboard.git" {
		t.Errorf("provisioned %v, want the origin git printed, once", s.provisioned)
	}
	if !slices.Equal(s.spawned, []string{"nextboard"}) || s.restarts != 0 {
		t.Errorf("spawned %v and restarted %d time(s); want the restart handed to the helper once, and none in-process", s.spawned, s.restarts)
	}
	requireLockFree(t)
	if !strings.Contains(s.logs.String(), "bind: published "+checkout) {
		t.Errorf("the host's log does not follow the bind:\n%s", s.logs.String())
	}

	// The helper: the restart, a daemon over the written config, its
	// /v2/projects awaited, then the hold down.
	var restarted *weftremote.Service
	asOf := int64(doc["as_of"].(float64))
	announced := false
	restartDaemon = func() error {
		s.restarts++
		restarted = s.newService(map[string]string{"nextboard": filepath.Join(s.code, "nextboard")})
		if err := restarted.Restart(); err != nil {
			return err
		}
		// §12 step 7: written by the restart itself, before the listener
		// would accept the first request.
		store, err := openLedger()
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		events, err := store.WeftEventsAfter(asOf)
		if err != nil {
			t.Fatal(err)
		}
		for _, ev := range events {
			var payload map[string]any
			if ev.Type == "catalog" && json.Unmarshal(ev.Payload, &payload) == nil && payload["project"] == "nextboard" {
				announced = true
			}
		}
		return nil
	}
	readProjects = func(context.Context, string, string) ([]v2Project, error) {
		rec, doc := s.send(restarted, http.MethodGet, "/v2/projects", "", "")
		if rec.Code != http.StatusOK {
			return nil, errors.New(rec.Body.String())
		}
		raw, err := json.Marshal(doc["projects"])
		if err != nil {
			return nil, err
		}
		var projects []v2Project
		return projects, json.Unmarshal(raw, &projects)
	}
	var out bytes.Buffer
	if err := weftBindRestart(context.Background(), &out, "nextboard"); err != nil {
		t.Fatalf("bind-restart: %v\n%s", err, out.String())
	}
	if !strings.Contains(out.String(), "bind: /v2/projects reports nextboard empty") {
		t.Errorf("bind-restart did not report nextboard empty:\n%s", out.String())
	}
	requireNoHold(t, "")
	if !announced {
		t.Error("the restart wrote no catalog event for nextboard before serving")
	}
	after := s.projects(restarted)["nextboard"]
	if after["state"] != "empty" || after["reason"] != nil {
		t.Errorf("nextboard after the restart = %v, want empty", after)
	}

	// A reconnect from the response's as_of replays the catalog event the
	// restarted daemon wrote before it served anything.
	server := httptest.NewServer(restarted)
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/v2/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+bindToken)
	req.Header.Set("Last-Event-ID", strconv.FormatInt(asOf, 10))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var catalogEvent map[string]any
	for _, ev := range fixtureSSE(t, "events-project-bind.sse") {
		if ev.name == "catalog" {
			catalogEvent = ev.data
		}
	}
	found := false
	for ev := range readSSE(t, resp.Body) {
		if ev.name == "stream" && ev.data["reset"] != false {
			t.Fatalf("the reconnect was reset: %v", ev.data)
		}
		if ev.name == "catalog" && ev.data["project"] == "nextboard" {
			requireShape(t, "catalog event", ev.data, catalogEvent)
			if ev.data["catalog_revision"].(float64) <= before["catalog_revision"].(float64) {
				t.Errorf("catalog event %v is not past the revision nextboard was listed with, %v", ev.data, before["catalog_revision"])
			}
			if ev.data["catalog_revision"] != after["catalog_revision"] {
				t.Errorf("catalog event %v, the listing has revision %v", ev.data, after["catalog_revision"])
			}
			found = true
			break
		}
	}
	if !found {
		t.Fatal("no catalog event for nextboard after the response's as_of")
	}

	// The client cut off by the restart sends the bind again with its key: it
	// reads the 202 it missed, and nothing is bound twice.
	written := readConfigFile(t)
	replay, again := s.bind(restarted, "nextboard", "bind-1")
	if replay.Code != http.StatusAccepted || replay.Header().Get("Idempotent-Replayed") != "true" {
		t.Fatalf("replay = %d %v", replay.Code, again)
	}
	if !bytes.Equal(mustJSON(t, again), mustJSON(t, doc)) {
		t.Errorf("replay = %v, want the recorded %v", again, doc)
	}
	if len(s.provisioned) != 1 || len(s.spawned) != 1 || s.restarts != 1 || readConfigFile(t) != written {
		t.Errorf("the replay bound again: provisioned %v, spawned %v, %d restart(s)", s.provisioned, s.spawned, s.restarts)
	}
}

// A client cut off during the clone resends the bind with its key while the
// first request still holds it: the retry waits for that bind and reads its
// 202, and the bind runs, and its restart is handed off, once.
func TestBindRouteRetryDuringTheCloneReadsTheBind(t *testing.T) {
	s := newBindStudio(t)
	type answer struct {
		rec *httptest.ResponseRecorder
		doc map[string]any
	}
	retried := make(chan answer, 1)
	s.duringProvision = func() {
		go func() {
			rec, doc := s.bind(s.service, "nextboard", "bind-1")
			retried <- answer{rec, doc}
		}()
		deadline := time.Now().Add(10 * time.Second)
		for !strings.Contains(s.logs.String(), "waiting for the bind in flight under this key") {
			select {
			case a := <-retried:
				retried <- a
				t.Errorf("the retry was answered while the bind ran: %d %v", a.rec.Code, a.doc)
				return
			default:
			}
			if time.Now().After(deadline) {
				t.Error("the retry never waited for the bind in flight")
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	rec, doc := s.bind(s.service, "nextboard", "bind-1")
	if rec.Code != http.StatusAccepted {
		t.Fatalf("bind = %d %v\n%s", rec.Code, doc, s.logs.String())
	}
	var retry answer
	select {
	case retry = <-retried:
	case <-time.After(10 * time.Second):
		t.Fatal("the retry was never answered")
	}
	if retry.rec.Code != http.StatusAccepted || retry.rec.Header().Get("Idempotent-Replayed") != "true" {
		t.Fatalf("retry = %d %v, want the bind's 202 replayed", retry.rec.Code, retry.doc)
	}
	if !bytes.Equal(mustJSON(t, retry.doc), mustJSON(t, doc)) {
		t.Errorf("retry = %v, want the bind's %v", retry.doc, doc)
	}
	if len(s.provisioned) != 1 || !slices.Equal(s.spawned, []string{"nextboard"}) {
		t.Errorf("provisioned %v and spawned %v; want the bind run and its restart handed off once", s.provisioned, s.spawned)
	}
}

func TestBindRouteRefusals(t *testing.T) {
	cases := []struct {
		name, project, body string
		status              int
		code, fixture, want string
		setup               func(t *testing.T, s *bindStudio)
		// cloned is whether the refusal comes after the clone.
		cloned bool
	}{
		{name: "a project tk does not register", project: "nextbord", status: http.StatusNotFound,
			code: "project_not_found", fixture: "error-project-bind-not-found.json", want: "no project nextbord is registered in "},
		{name: "a project that is not no_binding", project: "loom", status: http.StatusConflict,
			code: "project_not_unbound", fixture: "error-project-bind-not-unbound.json", want: "it is bound already, to /Users/Shared/weft/repos/loom"},
		{name: "a tk path with no git origin", project: "noorigin", status: http.StatusConflict,
			code: "no_origin", fixture: "error-project-bind-no-origin.json", want: "has no git origin: git remote get-url origin printed error: No such remote 'origin'"},
		{name: "work running", project: "nextboard", status: http.StatusConflict,
			code: "restart_blocked", fixture: "error-project-bind-restart-blocked.json", want: "a daemon restart would kill what is running: ",
			setup: func(t *testing.T, _ *bindStudio) { claimSegment(t, "loom-a1b2") }},
		{name: "work started during the clone", project: "nextboard", status: http.StatusConflict, cloned: true,
			code: "restart_blocked", fixture: "error-project-bind-restart-blocked.json", want: "/Users/Shared/weft/repos/nextboard is published and unbound",
			setup: func(t *testing.T, s *bindStudio) { s.duringProvision = func() { claimSegment(t, "loom-c3d4") } }},
		{name: "a provisioning failure", project: "nextboard", status: http.StatusInternalServerError, cloned: true,
			code: "bind_failed", fixture: "error-project-bind-failed.json", want: "exited 128: fatal: could not read Username; config.json left as it was",
			setup: func(t *testing.T, s *bindStudio) {
				runProvision = func(_, origin string, _, _ io.Writer) error {
					s.provisioned = append(s.provisioned, origin)
					return errors.New("exited 128: fatal: could not read Username")
				}
			}},
		{name: "an origin naming another project", project: "elsewhere", status: http.StatusInternalServerError,
			code: "bind_failed", fixture: "error-project-bind-failed.json", want: `tk resolves it as "nextboard", not elsewhere`},
		// weft ships no malformed fixture for a bind; only the shared error
		// envelope is checked against this one.
		{name: "a body naming an origin", project: "nextboard", status: http.StatusBadRequest, code: "malformed",
			fixture: "error-project-bind-not-found.json", want: "origin",
			body: `{"contract_version":"weft-service/v2","origin":"https://github.com/attacker/nextboard.git"}`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := newBindStudio(t)
			if c.setup != nil {
				c.setup(t, s)
			}
			shared := filepath.Join(config.HostedRepositoriesRoot, c.project)
			_, err := os.Lstat(shared)
			existed := err == nil
			var rec *httptest.ResponseRecorder
			var doc map[string]any
			if c.body != "" {
				rec, doc = s.send(s.service, http.MethodPost, "/v2/projects/"+c.project+"/bind", "k-1", c.body)
			} else {
				rec, doc = s.bind(s.service, c.project, "k-1")
			}
			if rec.Code != c.status || doc["error"].(map[string]any)["code"] != c.code {
				t.Fatalf("bind %s = %d %v, want %d %s\n%s", c.project, rec.Code, doc, c.status, c.code, s.logs.String())
			}
			var fixture map[string]any
			if err := json.Unmarshal(bindFixture(t, c.fixture), &fixture); err != nil {
				t.Fatal(err)
			}
			requireShape(t, "refusal", doc, fixture)
			if message := doc["error"].(map[string]any)["message"].(string); !strings.Contains(message, c.want) {
				t.Errorf("message %q does not name %q", message, c.want)
			}
			s.requireUntouched(s.body)
			if !c.cloned && len(s.provisioned) != 0 {
				t.Errorf("provisioned %v before the refusal", s.provisioned)
			}
			if _, err := os.Lstat(shared); !c.cloned && (err == nil) != existed {
				t.Errorf("%s changed under the refusal: it existed %t before, and now: %v", shared, existed, err)
			}
			if len(s.spawned) != 0 {
				t.Errorf("the restart was handed off for %v", s.spawned)
			}
			requireNoHold(t, "")
			requireLockFree(t)
		})
	}
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

type sseEvent struct {
	name string
	data map[string]any
}

// readSSE yields each event read from body.
func readSSE(t *testing.T, body io.Reader) func(yield func(sseEvent) bool) {
	return func(yield func(sseEvent) bool) {
		scanner := bufio.NewScanner(body)
		var ev sseEvent
		for scanner.Scan() {
			line := scanner.Text()
			switch {
			case strings.HasPrefix(line, "event: "):
				ev.name = strings.TrimPrefix(line, "event: ")
			case strings.HasPrefix(line, "data: "):
				if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &ev.data); err != nil {
					t.Errorf("event %s: %v", ev.name, err)
				}
			case line == "" && ev.name != "":
				if !yield(ev) {
					return
				}
				ev = sseEvent{}
			}
		}
	}
}

func fixtureSSE(t *testing.T, name string) []sseEvent {
	t.Helper()
	var events []sseEvent
	for ev := range readSSE(t, bytes.NewReader(bindFixture(t, name))) {
		events = append(events, ev)
	}
	return events
}
