// Package tkconfig reads ~/.ticket/config.yaml directly for whatever in
// shuttle needs tk's layout, or the tk server that stands in for it. tk's
// internal/project is unimportable from another module, and TK_STORE_ROOT is
// deliberately not used to find a local store: it relocates config and state
// paths and disables the watch loops in any `tk serve` that inherits it (§8.4).
package tkconfig

import (
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"gopkg.in/yaml.v3"
)

// RootNamespace is tk's built-in Root namespace. It mirrors
// internal/project.RootNamespace in github.com/EnderRealm/ticket, which
// pkg/ticket does not export. Root holds tickets and a mutation log but is
// bound to no repository, whatever config.yaml says about it.
const RootNamespace = "_root"

// storeRootEnv names an isolated tk store, and serverTokenFile is the bearer
// token file hosted mode reads when the config names none, beside the config.
// Both mirror internal/project in github.com/EnderRealm/ticket.
const (
	storeRootEnv    = "TK_STORE_ROOT"
	serverTokenFile = "server-token"
)

// Config is the part of config.yaml the providers read. Every other key —
// verify_allow, the per-project auto_link flags — is ignored rather than
// refused, because this is tk's file and tk owns its schema.
type Config struct {
	CentralRoot string             `yaml:"central_root"`
	Projects    map[string]Project `yaml:"projects"`
	// Server is the tk server this machine's tickets are on (hosted mode), and
	// ServerTokenFile the file holding its bearer token. Server is empty on a
	// machine that keeps its own store. On a hosted one CentralRoot, if the
	// config still names it, is a clone the server has replaced: nothing reads
	// or writes it.
	Server          string `yaml:"server"`
	ServerTokenFile string `yaml:"server_token_file"`
}

type Project struct {
	Path string `yaml:"path"`
}

// Load reads and validates the config at path.
func Load(path string) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	var c Config
	if err := yaml.Unmarshal(data, &c); err != nil {
		return Config{}, fmt.Errorf("%s: %w", path, err)
	}
	if err := c.resolveServer(path); err != nil {
		return Config{}, fmt.Errorf("%s: %w", path, err)
	}
	if !c.Hosted() && strings.TrimSpace(c.CentralRoot) == "" {
		return Config{}, fmt.Errorf("%s: central_root: required", path)
	}
	return c, nil
}

// resolveServer holds the hosted-mode keys to the rules tk holds them to: an
// http(s) URL with a host, plain http only to a loopback address since the
// token rides on every request, and an absolute token file. TK_STORE_ROOT
// names an isolated store, which never reaches the server, so under it the
// config is local and that store is the one read, not the clone central_root
// may still name.
func (c *Config) resolveServer(path string) error {
	raw := c.Server
	c.Server = strings.TrimRight(strings.TrimSpace(raw), "/")
	if c.Server == "" {
		return nil
	}
	if root, isolated := os.LookupEnv(storeRootEnv); isolated {
		if !filepath.IsAbs(root) {
			return fmt.Errorf("%s must be an absolute path, got %q", storeRootEnv, root)
		}
		c.Server, c.ServerTokenFile, c.CentralRoot = "", "", root
		return nil
	}
	u, err := url.Parse(c.Server)
	if err != nil || u.Host == "" || (u.Scheme != "https" && u.Scheme != "http") {
		return fmt.Errorf("server: %q is not an http(s) URL with a host", raw)
	}
	if ip := net.ParseIP(u.Hostname()); u.Scheme == "http" && (ip == nil || !ip.IsLoopback()) {
		return fmt.Errorf("server: %q is plain http to a non-loopback host, which would send the bearer token unencrypted: use https", raw)
	}
	if c.ServerTokenFile == "" {
		c.ServerTokenFile = filepath.Join(filepath.Dir(path), serverTokenFile)
	}
	if !filepath.IsAbs(c.ServerTokenFile) {
		return fmt.Errorf("server_token_file: %q must be an absolute path", c.ServerTokenFile)
	}
	return nil
}

// Hosted is whether this machine's tickets are on a tk server.
func (c Config) Hosted() bool { return c.Server != "" }

// Names returns the registered project names, sorted, so every provider walks
// the estate in the same order and two documents diff cleanly.
func (c Config) Names() []string {
	names := make([]string, 0, len(c.Projects))
	for name := range c.Projects {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// Unbound is a registered project that names no repository on this machine,
// with the reason, so a provider that walks repositories reports it rather
// than scanning nothing.
type Unbound struct {
	Name   string
	Reason string
}

// Repositories splits the registered projects into those bound to a
// repository — a non-empty path, never Root — and those that are not, both
// sorted. Ticket namespaces are a separate set: a namespace may hold tickets
// with no repository behind it, and only a bound one is ever handed to git,
// the commit journal or an execution path.
func (c Config) Repositories() (bound []string, unbound []Unbound) {
	for _, name := range c.Names() {
		switch {
		case name == RootNamespace:
			unbound = append(unbound, Unbound{Name: name, Reason: "Root is a ticket namespace bound to no repository"})
		case strings.TrimSpace(c.Projects[name].Path) == "":
			unbound = append(unbound, Unbound{Name: name, Reason: "registered with no repository path"})
		default:
			bound = append(bound, name)
		}
	}
	return bound, unbound
}

// TicketsRoot is the multistore root: <central_root>/tickets/<project>/*.md.
func (c Config) TicketsRoot() string {
	return filepath.Join(c.CentralRoot, "tickets")
}

// LocalTicketsRoot is TicketsRoot for a caller that opens the store itself. On
// a hosted machine it is refused: the clone central_root may still name would
// answer with stale tickets and take writes no other client sees.
func (c Config) LocalTicketsRoot() (string, error) {
	if c.Hosted() {
		return "", fmt.Errorf("tk is hosted at %s and shuttle does not serve this path there yet; no local store was opened in its place", c.Server)
	}
	return c.TicketsRoot(), nil
}

// StateDir is where pkg/ticket writes a project's mutations.jsonl and tk's
// journal its commits.jsonl. Derived from the config's own directory rather
// than $HOME so the two always name the same tree.
func StateDir(configPath, project string) string {
	return filepath.Join(filepath.Dir(configPath), "state", project)
}
