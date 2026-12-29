// Package tkservertest runs the real tk server, built from the tk module
// go.mod pins, over a temporary store on a loopback port, as the controlled
// service shuttle's hosted-mode tests read. Clients reach it through a front
// that counts requests and can cut, refuse or rewrite them.
package tkservertest

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	tkModule = "github.com/EnderRealm/ticket/v8"
	// ShuttleToken is the bearer token of the client shuttle calls as, a
	// delegate, and agentToken that of the one Call writes as.
	ShuttleToken = "shuttle-token"
	agentToken   = "agent-token"
	startTimeout = 10 * time.Second
)

// originalHome is HOME as the process started: the go command finds its caches
// under it, whatever a test has pointed HOME at since.
var originalHome = os.Getenv("HOME")

// Server is one tk server and the front before it.
type Server struct {
	// URL is the front's address, which outlives a Stop and Run.
	URL string

	t       testing.TB
	dir     string
	root    string
	bin     string
	clients string
	proxy   *httputil.ReverseProxy
	front   *httptest.Server

	mu        sync.Mutex
	backend   string
	process   *exec.Cmd
	requests  []string
	intercept func(http.ResponseWriter, *http.Request) bool
}

// Start runs a tk server over the store at root, laid out as TK_STORE_ROOT
// lays one out, until the test ends.
func Start(t testing.TB, root string) *Server {
	t.Helper()
	dir := t.TempDir()
	s := &Server{t: t, dir: dir, root: root, bin: filepath.Join(dir, "tk"), clients: filepath.Join(dir, "clients.yaml")}
	module := s.goCommand("list", "-m", "-f", "{{.Dir}}", tkModule)
	s.goCommand("build", "-C", strings.TrimSpace(module), "-o", s.bin, ".")
	clients := fmt.Sprintf("clients:\n  - name: agent\n    owner: true\n    token_sha256: %x\n  - name: shuttle\n    delegate: true\n    token_sha256: %x\n",
		sha256.Sum256([]byte(agentToken)), sha256.Sum256([]byte(ShuttleToken)))
	if err := os.WriteFile(s.clients, []byte(clients), 0o600); err != nil {
		t.Fatal(err)
	}
	s.proxy = &httputil.ReverseProxy{
		ErrorLog: log.New(io.Discard, "", 0),
		Rewrite: func(r *httputil.ProxyRequest) {
			s.mu.Lock()
			backend := s.backend
			s.mu.Unlock()
			r.SetURL(&url.URL{Scheme: "http", Host: backend})
		},
		// A stopped server is a 502 with no error body, as Caddy answers one.
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) { w.WriteHeader(http.StatusBadGateway) },
	}
	s.front = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		s.requests = append(s.requests, r.Method+" "+r.URL.Path)
		intercept := s.intercept
		s.mu.Unlock()
		if intercept == nil || !intercept(w, r) {
			s.proxy.ServeHTTP(w, r)
		}
	}))
	s.URL = s.front.URL
	s.Run()
	t.Cleanup(func() {
		s.Stop()
		s.front.CloseClientConnections()
		s.front.Close()
	})
	return s
}

func (s *Server) goCommand(args ...string) string {
	s.t.Helper()
	cmd := exec.Command("go", args...)
	cmd.Env = append(os.Environ(), "HOME="+originalHome)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		s.t.Fatalf("go %s: %v: %s", strings.Join(args, " "), err, stderr.String())
	}
	return string(out)
}

// Run starts the server on its store, which it must not be serving already.
func (s *Server) Run() {
	s.t.Helper()
	cmd := exec.Command(s.bin, "server", "--listen", "127.0.0.1:0", "--clients", s.clients)
	cmd.Env = []string{"HOME=" + s.dir, "PATH=" + os.Getenv("PATH"), "TK_STORE_ROOT=" + s.root}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		s.t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		s.t.Fatal(err)
	}
	s.mu.Lock()
	s.process = cmd
	s.mu.Unlock()
	listening, said := make(chan string, 1), make(chan string, 1)
	go func() {
		var printed strings.Builder
		lines := bufio.NewScanner(stderr)
		for lines.Scan() {
			if _, addr, ok := strings.Cut(lines.Text(), "listening on "); ok {
				listening <- addr
				_, _ = io.Copy(io.Discard, stderr)
				return
			}
			printed.WriteString(lines.Text() + "\n")
		}
		said <- printed.String()
	}()
	select {
	case addr := <-listening:
		s.mu.Lock()
		s.backend = addr
		s.mu.Unlock()
	case printed := <-said:
		s.t.Fatalf("tk server did not start: %s", printed)
	case <-time.After(startTimeout):
		s.t.Fatal("tk server did not listen in time")
	}
}

// Undelegate restarts the server on a clients file that does not mark
// shuttle's client a delegate.
func (s *Server) Undelegate() {
	s.t.Helper()
	clients, err := os.ReadFile(s.clients)
	if err != nil {
		s.t.Fatal(err)
	}
	s.Stop()
	if err := os.WriteFile(s.clients, []byte(strings.Replace(string(clients), "    delegate: true\n", "", 1)), 0o600); err != nil {
		s.t.Fatal(err)
	}
	s.Run()
}

// Stop ends the server and every connection through the front; until Run the
// front answers 502.
func (s *Server) Stop() {
	s.mu.Lock()
	cmd := s.process
	s.process = nil
	s.mu.Unlock()
	if cmd == nil {
		return
	}
	_ = cmd.Process.Kill()
	_ = cmd.Wait()
	s.front.CloseClientConnections()
}

// Intercept sets a handler that sees each request first and is whether it
// answered it; nil passes every request to the server.
func (s *Server) Intercept(f func(http.ResponseWriter, *http.Request) bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.intercept = f
}

// Cut passes an intercepted request to the server and drops the connection
// before its answer, so the caller cannot tell whether it was served. It does
// not return.
func (s *Server) Cut(r *http.Request) {
	s.proxy.ServeHTTP(httptest.NewRecorder(), r)
	panic(http.ErrAbortHandler)
}

// Requests are the requests that reached the front since the last call, each
// its method and path.
func (s *Server) Requests() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	requests := slices.Clone(s.requests)
	s.requests = nil
	return requests
}

// Call runs a ticket operation as another client would, past the front, so it
// is neither counted nor intercepted.
func (s *Server) Call(tool string, args map[string]any) map[string]any {
	s.t.Helper()
	body, err := json.Marshal(args)
	if err != nil {
		s.t.Fatal(err)
	}
	s.mu.Lock()
	backend := s.backend
	s.mu.Unlock()
	req, err := http.NewRequest(http.MethodPost, "http://"+backend+"/api/"+tool, bytes.NewReader(body))
	if err != nil {
		s.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+agentToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		s.t.Fatal(err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		s.t.Fatal(err)
	}
	var out map[string]any
	if resp.StatusCode != http.StatusOK || json.Unmarshal(data, &out) != nil {
		s.t.Fatalf("%s %s = %d %s", tool, body, resp.StatusCode, data)
	}
	return out
}

// Config is the hosted-mode keys of a tk config that names this server, with
// shuttle's token written beside the server's own files.
func (s *Server) Config() string {
	s.t.Helper()
	path := filepath.Join(s.dir, "server-token")
	if err := os.WriteFile(path, []byte(ShuttleToken+"\n"), 0o600); err != nil {
		s.t.Fatal(err)
	}
	return "server: " + s.URL + "\nserver_token_file: " + path + "\n"
}
