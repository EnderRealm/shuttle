package weftremote

import "net/http"

const (
	reportTokenCapability = "report_token"
	// reportIntakeUnconfigured is service-image-reader-not-served.json's
	// reason for report_token.
	reportIntakeUnconfigured = "no report intake is configured on this host"
)

// reportIntakeToken reads the report-only token at use time, as
// imageReaderToken reads its token.
func (s *Service) reportIntakeToken() (string, error) {
	return s.keychainToken("weft.report_intake.keychain_item", s.cfg.Weft.ReportIntake.KeychainItem)
}

// handleReportToken hands a client the token its sender files reports with,
// and the intake's origin (§5.8): the one response that carries the token.
// The intake is served on the host's own listener, so its origin is
// weft.listen, which Listen binds as given.
func (s *Service) handleReportToken(w http.ResponseWriter) {
	listed, tokens := s.resolvedCapabilities()
	token := tokens[reportTokenCapability]
	if token == "" {
		s.capabilityNotServed(w, listed, reportTokenCapability)
		return
	}
	s.stateMu.RLock()
	asOf, err := s.store.WeftAsOf()
	s.stateMu.RUnlock()
	if err != nil {
		s.v2Internal(w, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	s.read(w, asOf, map[string]any{reportTokenCapability: map[string]any{
		"origin": "http://" + s.cfg.Weft.Listen, "token": token,
	}})
}
