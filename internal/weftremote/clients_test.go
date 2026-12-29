package weftremote

import (
	"bytes"
	"database/sql"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"shuttle/internal/ledger"
)

const (
	macDevice    = "5f0c9a7e-2b14-4c8d-9e31-7a6b5c4d3e2f"
	macUserAgent = "Weft/142 CFNetwork/3896.200.61 Darwin/27.2.0"
	iosUserAgent = "weft/139 CFNetwork/3896.200.61 Darwin/27.2.0"
)

func macHeaders() http.Header {
	return http.Header{
		"User-Agent":     {macUserAgent},
		deviceIDHeader:   {macDevice},
		deviceNameHeader: {"Steve%E2%80%99s%20MacBook"},
		platformHeader:   {platformMacOS},
		buildHeader:      {"142"},
	}
}

// with is h with name set to values, or removed for none.
func with(h http.Header, name string, values ...string) http.Header {
	h = h.Clone()
	delete(h, name)
	if len(values) > 0 {
		h[name] = values
	}
	return h
}

// call makes a GET of path from ip carrying headers, authorized unless they
// carry an Authorization of their own.
func (f *serviceFixture) call(path, ip string, headers http.Header) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, path, nil)
	req.RemoteAddr = ip + ":52110"
	req.Header = headers.Clone()
	if req.Header == nil {
		req.Header = http.Header{}
	}
	if _, ok := req.Header["Authorization"]; !ok {
		req.Header.Set("Authorization", "Bearer secret-token")
	}
	rec := httptest.NewRecorder()
	f.service.ServeHTTP(rec, req)
	return rec
}

func (f *serviceFixture) connect(t *testing.T, ip string, headers http.Header) {
	t.Helper()
	if rec := f.call("/v2/service", ip, headers); rec.Code != http.StatusOK {
		t.Fatalf("GET /v2/service = %d %s", rec.Code, rec.Body.String())
	}
}

// requireClients holds the ledger's list to want, each row written
// "device|name|platform|build|last_seen" with "?" for a field not known.
func (f *serviceFixture) requireClients(t *testing.T, when string, want ...string) {
	t.Helper()
	clients, err := f.store.WeftClients()
	if err != nil {
		t.Fatal(err)
	}
	field := func(v sql.NullString) string {
		if !v.Valid {
			return "?"
		}
		return v.String
	}
	var got []string
	for _, c := range clients {
		got = append(got, strings.Join([]string{c.Device, field(c.Name), field(c.Platform), field(c.Build), c.LastSeen}, "|"))
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s: clients = %q, want %q", when, got, want)
	}
}

// clock drives the store's clock from the instant it returns.
func (f *serviceFixture) clock() *time.Time {
	now := time.Date(2026, 12, 28, 9, 0, 0, 0, time.UTC)
	f.store.SetClock(func() time.Time { return now })
	return &now
}

func (f *serviceFixture) ledgerDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+filepath.Join(f.root, "runs.db"))
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { db.Close() })
	return db
}

func TestClientBuildRecorded(t *testing.T) {
	f := newServiceFixture(t)
	now := f.clock()
	f.connect(t, "100.64.0.2", macHeaders())
	first := macDevice + "|Steve’s MacBook|macOS|142|2026-12-28T09:00:00Z"
	f.requireClients(t, "after a request", first)

	if err := f.store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err := ledger.Open(filepath.Join(f.root, "runs.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	service, err := New(f.service.cfg, store, "secret-token", f.root, log.New(io.Discard, "", 0))
	if err != nil {
		t.Fatal(err)
	}
	f.store, f.service = store, service
	f.store.SetClock(func() time.Time { return *now })
	f.requireClients(t, "after a restart", first)

	// An update is recorded at once, inside the minute last-seen is held for.
	*now = now.Add(5 * time.Second)
	f.connect(t, "100.64.0.2", with(with(macHeaders(), buildHeader, "143"), "User-Agent", strings.Replace(macUserAgent, "142", "143", 1)))
	f.requireClients(t, "after an update", macDevice+"|Steve’s MacBook|macOS|143|2026-12-28T09:00:05Z")
}

func TestClientRecordedOnlyForAnAuthorizedV2Request(t *testing.T) {
	f := newServiceFixture(t)
	for _, authorization := range [][]string{nil, {"Bearer wrong-token"}, {"Basic secret-token"}} {
		headers := macHeaders()
		headers["Authorization"] = authorization
		if rec := f.call("/v2/service", "100.64.0.2", headers); rec.Code != http.StatusUnauthorized {
			t.Fatalf("Authorization %q = %d, want 401", authorization, rec.Code)
		}
	}
	f.call("/v1/tickets", "100.64.0.2", macHeaders())
	f.requireClients(t, "after refused and v1 requests")
}

func TestClientWithoutHeadersListedFromUserAgent(t *testing.T) {
	f := newServiceFixture(t)
	now := f.clock()
	agent := func(ua string) http.Header { return http.Header{"User-Agent": {ua}} }
	f.connect(t, "100.64.0.2", agent(macUserAgent))
	f.connect(t, "100.64.0.3", agent(iosUserAgent))
	f.connect(t, "100.64.0.4", agent("Weft (unknown version) CFNetwork/3896.200.61 Darwin/27.2.0"))
	const at = "|2026-12-28T09:00:00Z"
	phone, unbundled := "iOS@100.64.0.3|100.64.0.3|iOS|139"+at, "macOS@100.64.0.4|100.64.0.4|macOS|?"+at
	f.requireClients(t, "old apps", phone, "macOS@100.64.0.2|100.64.0.2|macOS|142"+at, unbundled)

	// Updated, the Mac's app is one client, under its device id.
	*now = now.Add(time.Second)
	f.connect(t, "100.64.0.2", with(macHeaders(), buildHeader, "143"))
	f.requireClients(t, "one updated", macDevice+"|Steve’s MacBook|macOS|143|2026-12-28T09:00:01Z", phone, unbundled)
}

func TestNonWeftCallersAreNotListed(t *testing.T) {
	f := newServiceFixture(t)
	for _, ua := range []string{
		"", "Go-http-client/1.1", "curl/8.7.1", "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)",
		"WeftMap/142 CFNetwork/3896.200.61 Darwin/27.2.0",
		"weft-operator (unknown version) CFNetwork/3896.200.61 Darwin/27.2.0",
		"Weft/142", "NotWeft/142 CFNetwork/3896.200.61 Darwin/27.2.0",
	} {
		f.connect(t, "100.64.0.2", http.Header{"User-Agent": {ua}})
	}
	f.connect(t, "100.64.0.2", nil)
	f.requireClients(t, "after other callers")
}

// A header not of §4.4's form is ignored alone, and its request is answered as
// it is with no client header at all.
func TestMalformedClientHeadersNeverChangeTheAnswer(t *testing.T) {
	f := newServiceFixture(t)
	f.clock()
	plain := f.call("/v2/service", "100.64.0.2", nil)
	if plain.Code != http.StatusOK {
		t.Fatalf("GET /v2/service = %d %s", plain.Code, plain.Body.String())
	}
	const at = "|2026-12-28T09:00:00Z"
	named := macDevice + "|Steve’s MacBook|macOS|142" + at
	unidentified := "macOS@100.64.0.2|Steve’s MacBook|macOS|142" + at
	noUA := with(macHeaders(), "User-Agent")
	for _, c := range []struct {
		name    string
		headers http.Header
		want    string
	}{
		{"well formed", macHeaders(), named},
		{"longest forms", with(with(with(noUA, deviceIDHeader, strings.Repeat("a", 64)), deviceNameHeader,
			strings.Repeat("%F0%9F%92%BB", 64)), buildHeader, strings.Repeat("9", 18)),
			strings.Repeat("a", 64) + "|" + strings.Repeat("💻", 64) + "|macOS|" + strings.Repeat("9", 18) + at},
		{"dev build", with(macHeaders(), buildHeader, "dev"), macDevice + "|Steve’s MacBook|macOS|dev" + at},

		{"empty id", with(macHeaders(), deviceIDHeader, ""), unidentified},
		{"id of other characters", with(macHeaders(), deviceIDHeader, "macOS@100.64.0.9"), unidentified},
		{"oversized id", with(macHeaders(), deviceIDHeader, strings.Repeat("a", 65)), unidentified},
		{"repeated id", with(macHeaders(), deviceIDHeader, macDevice, macDevice), unidentified},
		{"no id and no app", with(noUA, deviceIDHeader), ""},

		{"missing name", with(macHeaders(), deviceNameHeader), macDevice + "|?|macOS|142" + at},
		{"blank name", with(macHeaders(), deviceNameHeader, "%20%09"), macDevice + "|?|macOS|142" + at},
		{"oversized name", with(macHeaders(), deviceNameHeader, strings.Repeat("a", 65)), macDevice + "|?|macOS|142" + at},
		{"huge name", with(macHeaders(), deviceNameHeader, strings.Repeat("%41", 100_000)), macDevice + "|?|macOS|142" + at},
		{"unencoded name", with(macHeaders(), deviceNameHeader, "Steve MacBook"), macDevice + "|?|macOS|142" + at},
		{"lower-case hex", with(macHeaders(), deviceNameHeader, "Steve%e2%80%99s"), macDevice + "|?|macOS|142" + at},
		{"encoded unreserved", with(macHeaders(), deviceNameHeader, "%53teve"), macDevice + "|?|macOS|142" + at},
		{"truncated escape", with(macHeaders(), deviceNameHeader, "Steve%E"), macDevice + "|?|macOS|142" + at},
		{"name not UTF-8", with(macHeaders(), deviceNameHeader, "Steve%FF"), macDevice + "|?|macOS|142" + at},
		{"repeated name", with(macHeaders(), deviceNameHeader, "One", "Two"), macDevice + "|?|macOS|142" + at},

		{"unknown platform", with(macHeaders(), platformHeader, "macos"), macDevice + "|Steve’s MacBook|?|142" + at},
		{"repeated platform", with(macHeaders(), platformHeader, "macOS", "iOS"), macDevice + "|Steve’s MacBook|?|142" + at},

		{"build of other characters", with(noUA, buildHeader, "1.42"), macDevice + "|Steve’s MacBook|macOS|?" + at},
		{"oversized build", with(noUA, buildHeader, strings.Repeat("9", 19)), macDevice + "|Steve’s MacBook|macOS|?" + at},
		{"repeated build", with(noUA, buildHeader, "142", "143"), macDevice + "|Steve’s MacBook|macOS|?" + at},
		{"build read from the User-Agent", with(macHeaders(), buildHeader, "1.42"), named},
	} {
		rec := f.call("/v2/service", "100.64.0.2", c.headers)
		if rec.Code != plain.Code || rec.Body.String() != plain.Body.String() || !reflect.DeepEqual(rec.Header(), plain.Header()) {
			t.Errorf("%s: answered %d %v %s, want %d %v %s", c.name, rec.Code, rec.Header(), rec.Body.String(),
				plain.Code, plain.Header(), plain.Body.String())
		}
		if c.want == "" {
			f.requireClients(t, c.name)
			continue
		}
		f.requireClients(t, c.name, c.want)
		device, _, _ := strings.Cut(c.want, "|")
		if err := f.store.ForgetWeftClient(device); err != nil {
			t.Fatal(err)
		}
	}

	// What a header that cannot be read leaves is what the host already holds.
	f.connect(t, "100.64.0.2", macHeaders())
	f.connect(t, "100.64.0.2", http.Header{deviceIDHeader: {macDevice}, buildHeader: {"1.43"}})
	f.requireClients(t, "a known device's unreadable report", named)
}

func TestClientRequestsAreNotEachALedgerWrite(t *testing.T) {
	f := newServiceFixture(t)
	now := f.clock()
	// data_version moves on this connection once another commits a write.
	db := f.ledgerDB(t)
	version := func() (v int64) {
		t.Helper()
		if err := db.QueryRow(`PRAGMA data_version`).Scan(&v); err != nil {
			t.Fatal(err)
		}
		return v
	}
	old := http.Header{"User-Agent": {iosUserAgent}}
	f.connect(t, "100.64.0.2", macHeaders())
	f.connect(t, "100.64.0.3", old)
	written := version()
	for range 20 {
		*now = now.Add(2 * time.Second)
		f.connect(t, "100.64.0.2", macHeaders())
		f.connect(t, "100.64.0.3", old)
	}
	if v := version(); v != written {
		t.Fatalf("repeat requests inside a minute wrote the ledger: data_version %d, want %d", v, written)
	}
	*now = now.Add(20 * time.Second)
	f.connect(t, "100.64.0.2", macHeaders())
	if v := version(); v == written {
		t.Fatal("a request a minute on did not write last_seen")
	}
	f.requireClients(t, "a minute on", macDevice+"|Steve’s MacBook|macOS|142|2026-12-28T09:01:00Z",
		"iOS@100.64.0.3|100.64.0.3|iOS|139|2026-12-28T09:00:00Z")
}

// The CLI forgets from its own process, so the host must list the device again
// on its next request, whatever it last wrote.
func TestForgottenClientIsListedAgainWhenItConnects(t *testing.T) {
	f := newServiceFixture(t)
	f.clock()
	f.connect(t, "100.64.0.2", macHeaders())
	cli, err := ledger.Open(filepath.Join(f.root, "runs.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	if err := cli.ForgetWeftClient(macDevice); err != nil {
		t.Fatal(err)
	}
	f.requireClients(t, "forgotten")
	f.connect(t, "100.64.0.2", macHeaders())
	f.requireClients(t, "connected again", macDevice+"|Steve’s MacBook|macOS|142|2026-12-28T09:00:00Z")
}

func TestClientLedgerFailureIsLoggedAndTheRequestAnswered(t *testing.T) {
	f := newServiceFixture(t)
	var logged bytes.Buffer
	f.service.log = log.New(&logged, "", 0)
	if _, err := f.ledgerDB(t).Exec(`DROP TABLE weft_clients`); err != nil {
		t.Fatal(err)
	}
	f.connect(t, "100.64.0.2", macHeaders())
	if !strings.Contains(logged.String(), "record client: ") {
		t.Fatalf("log = %q, want the failure to record", logged.String())
	}
}
