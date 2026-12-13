package weftremote

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"time"

	"shuttle/internal/config"
)

// The puller (snag report contract §10.4) files the reports web apps drop in
// Folio: it lists what Folio holds, posts each held report's bytes to the
// intake on loopback, and deletes it from Folio on 202 and on nothing else.
// What persists across a restart is Folio's own held state.
const (
	pullerLogFile = "report-puller.log"
	// reportPullInterval is how often the puller polls Folio while each poll
	// is clean, and reportPullBackoffCap the longest it waits after polls that
	// were not.
	reportPullInterval   = time.Minute
	reportPullBackoffCap = 15 * time.Minute
	// reportPullBound bounds each call the puller makes, a fetch of a report
	// up to maxReportBytes included.
	reportPullBound  = time.Minute
	folioReportsPath = "/api/snag/reports"
)

// reportPuller holds what one daemon's puller needs: where the loopback
// intake listens, and the log each poll, send and answer is written to.
type reportPuller struct {
	s      *Service
	intake string
	log    *log.Logger
}

// folioReport is one entry of Folio's list of the reports it holds.
type folioReport struct {
	Report string `json:"report"`
	State  string `json:"state"`
}

// pullReports runs the puller until ctx ends, where Folio and the report
// intake are both configured.
func (s *Service) pullReports(ctx context.Context) {
	p := s.startPuller(ctx)
	if p == nil {
		return
	}
	wait := s.reportPull
	for {
		if p.poll(ctx) {
			wait = s.reportPull
		} else {
			wait = min(wait*2, reportPullBackoffCap)
			p.log.Printf("poll: backing off, next poll in %s", wait)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

// startPuller opens the puller's log and binds the loopback intake, which
// serves only the intake route through handleSnagReport, so every check the
// intake makes holds for what the puller posts. It is nil, with why in the
// host log, where the puller cannot run; the weft service carries on without
// it.
func (s *Service) startPuller(ctx context.Context) *reportPuller {
	if s.cfg.Weft.Folio == (config.Folio{}) || s.cfg.Weft.ReportIntake.KeychainItem == "" {
		s.log.Printf("snag puller host=%s: off: it needs weft.folio and weft.report_intake.keychain_item", s.hostID)
		return nil
	}
	file, err := os.OpenFile(filepath.Join(s.home, pullerLogFile), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		s.log.Printf("snag puller host=%s: off: %v", s.hostID, err)
		return nil
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		file.Close()
		s.log.Printf("snag puller host=%s: off: the loopback intake could not be bound: %v", s.hostID, err)
		return nil
	}
	server := &http.Server{ReadHeaderTimeout: 10 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != snagReportsPath {
			http.NotFound(w, r)
			return
		}
		s.handleSnagReport(w, r)
	})}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdown)
		file.Close()
	}()
	go func() { _ = server.Serve(listener) }()
	p := &reportPuller{s: s, intake: "http://" + listener.Addr().String() + snagReportsPath, log: log.New(file, "", log.LstdFlags)}
	s.log.Printf("snag puller host=%s: pulling reports from %s into the intake on %s, logging to %s",
		s.hostID, s.cfg.Weft.Folio.Origin, listener.Addr(), file.Name())
	return p
}

// poll lists the reports Folio holds and takes each held one in turn, oldest
// first, and is whether the poll was clean. It stops at the first report left
// held for a reason that may clear, which the next poll sends again.
func (p *reportPuller) poll(ctx context.Context) bool {
	token, err := p.s.keychainToken("weft.folio.keychain_item", p.s.cfg.Weft.Folio.KeychainItem)
	if err != nil {
		p.log.Printf("poll: %v", err)
		return false
	}
	var list struct {
		Reports []folioReport `json:"reports"`
	}
	status, body, err := p.folio(ctx, token, http.MethodGet, folioReportsPath, nil, maxReportBytes)
	if err == nil && status == http.StatusOK {
		err = json.Unmarshal(body, &list)
	} else if err == nil {
		err = fmt.Errorf("Folio answered %d", status)
	}
	if err != nil {
		p.log.Printf("poll: the reports Folio holds were not listed: %v", err)
		return false
	}
	var held []string
	for _, r := range list.Reports {
		if r.State == "held" {
			held = append(held, r.Report)
		}
	}
	p.log.Printf("poll: Folio holds %d report(s), %d held", len(list.Reports), len(held))
	for _, id := range held {
		if !p.pull(ctx, token, id) {
			return false
		}
	}
	return true
}

// pull fetches the report, posts its bytes unchanged to the intake, and acts
// on the answer (§10.4), and is whether it is settled: deleted, or marked
// refused. Its log lines name the id, the size, the status and the code,
// never a token, the words or the picture (§7).
func (p *reportPuller) pull(ctx context.Context, folioToken, id string) bool {
	path := folioReportsPath + "/" + url.PathEscape(id)
	// One byte over the limit, so the intake answers an oversized report 413.
	status, report, err := p.folio(ctx, folioToken, http.MethodGet, path, nil, maxReportBytes+1)
	if err == nil && status != http.StatusOK {
		err = fmt.Errorf("Folio answered %d", status)
	}
	if err != nil {
		p.log.Printf("report %s: not fetched from Folio: %v", id, err)
		return false
	}
	intakeToken, err := p.s.reportIntakeToken()
	if err != nil {
		p.log.Printf("report %s: left held in Folio: %v", id, err)
		return false
	}
	p.log.Printf("report %s: sending %d bytes to the intake", id, len(report))
	status, answer, err := p.send(ctx, intakeToken, report)
	if err != nil {
		p.log.Printf("report %s: the intake gave no answer, left held in Folio: %v", id, err)
		return false
	}
	code := answerCode(answer)
	switch {
	case status == http.StatusAccepted:
		p.log.Printf("report %s: the intake answered %d accepted", id, status)
		if status, _, err := p.folio(ctx, folioToken, http.MethodDelete, path, nil, maxAnswerBytes); err != nil || status != http.StatusNoContent {
			p.log.Printf("report %s: not deleted from Folio, sent again at the next poll: %s", id, folioOutcome(status, err))
			return false
		}
		p.log.Printf("report %s: deleted from Folio", id)
		return true
	case status == http.StatusUnauthorized || status == http.StatusRequestTimeout || status == http.StatusTooManyRequests || status >= 500:
		p.log.Printf("report %s: the intake answered %d %s, left held in Folio", id, status, code)
		return false
	}
	p.log.Printf("report %s: the intake answered %d %s, refused", id, status, code)
	var answered any = string(answer)
	if json.Valid(answer) {
		answered = json.RawMessage(answer)
	}
	refusal, err := json.Marshal(map[string]any{"status": status, "body": answered})
	if err != nil {
		p.log.Printf("report %s: not marked refused in Folio: %v", id, err)
		return false
	}
	if status, _, err := p.folio(ctx, folioToken, http.MethodPost, path+"/refusal", refusal, maxAnswerBytes); err != nil || status != http.StatusNoContent {
		p.log.Printf("report %s: not marked refused in Folio, sent again at the next poll: %s", id, folioOutcome(status, err))
		return false
	}
	p.log.Printf("report %s: marked refused in Folio with %d %s", id, status, code)
	return true
}

// folio makes one call to Folio with its agent token, and is the status and
// the body read up to limit.
func (p *reportPuller) folio(ctx context.Context, token, method, path string, body []byte, limit int64) (int, []byte, error) {
	ctx, cancel := context.WithTimeout(ctx, reportPullBound)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, p.s.cfg.Weft.Folio.Origin+path, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	client := p.s.folioClient
	if client == nil {
		client = &http.Client{Timeout: reportPullBound}
	}
	return readAnswer(client, req, limit)
}

// send posts the report's bytes to the loopback intake with the report-only
// token, and is the intake's status and answer.
func (p *reportPuller) send(ctx context.Context, token string, report []byte) (int, []byte, error) {
	ctx, cancel := context.WithTimeout(ctx, reportPullBound)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.intake, bytes.NewReader(report))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	return readAnswer(&http.Client{Timeout: reportPullBound}, req, maxAnswerBytes)
}

func readAnswer(client *http.Client, req *http.Request, limit int64) (int, []byte, error) {
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, limit))
	if err != nil {
		return 0, nil, err
	}
	return resp.StatusCode, body, nil
}

// answerCode is the code of the intake's refusal (§3.4), or "-".
func answerCode(answer []byte) string {
	var refusal struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if json.Unmarshal(answer, &refusal) != nil || refusal.Error.Code == "" {
		return "-"
	}
	return refusal.Error.Code
}

func folioOutcome(status int, err error) string {
	if err != nil {
		return err.Error()
	}
	return fmt.Sprintf("Folio answered %d", status)
}
