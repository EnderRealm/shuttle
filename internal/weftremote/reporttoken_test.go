package weftremote

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"shuttle/internal/config"
)

// reportTokenDeclared is report_token as discovery declares it.
func (s *studio) reportTokenDeclared() map[string]any {
	s.t.Helper()
	for _, c := range s.get("/v2/service")["service"].(map[string]any)["capabilities"].([]any) {
		if c := c.(map[string]any); c["id"] == reportTokenCapability {
			return c
		}
	}
	s.t.Fatalf("discovery declares no %s", reportTokenCapability)
	return nil
}

func TestReportTokenServedFromTheIntake(t *testing.T) {
	s := newStudio(t)
	logs := s.capture()
	s.probed()
	var fixture map[string]any
	fixtureJSON(t, "report-token.json", &fixture)
	want := fixture["report_token"].(map[string]any)
	token := want["token"].(string)
	reads := 0
	s.service.printPassword = func(item string) ([]byte, error) {
		if item != reportItem {
			t.Errorf("read keychain item %q", item)
		}
		reads++
		return printedBy(token), nil
	}

	// No intake configured: not served, and the route refuses as the fixture
	// does, reading nothing.
	if declared := s.reportTokenDeclared(); declared["state"] != "not_served" || declared["reason"] != reportIntakeUnconfigured {
		t.Errorf("unconfigured report_token = %v", declared)
	}
	rec := s.request(t, http.MethodGet, "/v2/report-token", "", "")
	body := decode(t, rec.Body.Bytes())
	learn(decode(t, fixtureBytes(t, "error-report-token-not-served.json"))).check(t, "not served", body)
	if got, want := body.(map[string]any)["error"].(map[string]any)["message"], s.fixtureMessage("error-report-token-not-served.json"); rec.Code != http.StatusNotImplemented || got != want {
		t.Errorf("GET /v2/report-token unconfigured = %d %q, want 501 %q", rec.Code, got, want)
	}
	if reads != 0 {
		t.Errorf("an unconfigured host read the keychain %d times", reads)
	}

	// Configured: the intake's origin is the host's listener, and the token is
	// the one the intake takes.
	s.cfg.Weft.Listen = strings.TrimPrefix(want["origin"].(string), "http://")
	s.cfg.Weft.ReportIntake = config.ReportIntake{KeychainItem: reportItem}
	if declared := s.reportTokenDeclared(); declared["state"] != "served" || declared["reason"] != nil {
		t.Errorf("configured report_token = %v", declared)
	}
	for _, auth := range []string{"", "Bearer " + token} {
		req := httptest.NewRequest(http.MethodGet, "/v2/report-token", nil)
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		rec := httptest.NewRecorder()
		s.service.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized || strings.Contains(rec.Body.String(), token) {
			t.Errorf("GET /v2/report-token with %q = %d %s", auth, rec.Code, rec.Body.String())
		}
	}
	rec = s.request(t, http.MethodGet, "/v2/report-token", "", "")
	if rec.Code != http.StatusOK || rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("GET /v2/report-token = %d %v %s", rec.Code, rec.Header(), rec.Body.String())
	}
	got := decode(t, rec.Body.Bytes()).(map[string]any)
	learn(decode(t, fixtureBytes(t, "report-token.json"))).check(t, "report-token", got)
	if got["host_id"] != s.service.hostID || !reflect.DeepEqual(got["report_token"], want) {
		t.Errorf("report token = %s, report-token.json has %v", rec.Body.String(), want)
	}

	// The token is in that response alone: not in discovery, an event or the
	// log.
	doc, _ := json.Marshal(s.get("/v2/service"))
	server := httptest.NewServer(s.service)
	t.Cleanup(server.Close)
	events, end := openStream(t, server, "0"), s.asOf()
	var stream strings.Builder
	for seen := int64(0); seen < end; {
		ev := events.next(t)
		stream.WriteString(ev.data)
		if ev.id != "" {
			seen = int64(decode(t, []byte(ev.id)).(float64))
		}
	}
	for where, text := range map[string]string{"discovery": string(doc), "the stream": stream.String(), "the log": logs.String()} {
		if strings.Contains(text, token) {
			t.Errorf("%s carries the report token", where)
		}
	}
}
