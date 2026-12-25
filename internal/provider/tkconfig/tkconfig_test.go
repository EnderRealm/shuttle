package tkconfig

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The switch is tk's own (§8.4): a config naming server is hosted, held to
// tk's rules for the URL and the token file, unless TK_STORE_ROOT names an
// isolated store, which is then the one read.
func TestLoadHosted(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	load := func(body string) (Config, error) {
		t.Helper()
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return Load(path)
	}

	local, err := load("central_root: /store\n")
	if err != nil || local.Hosted() {
		t.Fatalf("a config with no server = %+v, %v", local, err)
	}
	if root, err := local.LocalTicketsRoot(); err != nil || root != "/store/tickets" {
		t.Fatalf("local tickets root = %q, %v", root, err)
	}

	hosted, err := load("server: https://tk.example.com/\n")
	if err != nil || !hosted.Hosted() || hosted.Server != "https://tk.example.com" ||
		hosted.ServerTokenFile != filepath.Join(dir, "server-token") {
		t.Fatalf("a config naming a server = %+v, %v", hosted, err)
	}
	if root, err := hosted.LocalTicketsRoot(); root != "" || err == nil || !strings.Contains(err.Error(), "tk is hosted at https://tk.example.com") {
		t.Fatalf("local tickets root of a hosted machine = %q, %v", root, err)
	}

	for body, want := range map[string]string{
		"server: tk.example.com\n":                                  "not an http(s) URL",
		"server: http://tk.example.com\n":                           "use https",
		"server: http://127.0.0.1:7600\nserver_token_file: token\n": "absolute path",
		"projects: {}\n":                                            "central_root: required",
	} {
		if cfg, err := load(body); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q = %+v, %v, want %q", body, cfg, err, want)
		}
	}

	t.Setenv("TK_STORE_ROOT", "/trial")
	isolated, err := load("central_root: /clone\nserver: https://tk.example.com\n")
	if err != nil || isolated.Hosted() || isolated.TicketsRoot() != "/trial/tickets" {
		t.Fatalf("a hosted config under TK_STORE_ROOT = %+v, %v", isolated, err)
	}
	t.Setenv("TK_STORE_ROOT", "trial")
	if cfg, err := load("server: https://tk.example.com\n"); err == nil {
		t.Fatalf("a relative TK_STORE_ROOT = %+v", cfg)
	}
}
