package weftremote

import (
	"bytes"
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"sync"
	"time"
)

// folioPushBound bounds one push of a book's state to Folio.
const folioPushBound = 10 * time.Second

// bookPush is a book's state waiting to be pushed to its artifact's live
// state: the book as GET /v2/books/{project}/{slug} serves it, at revision.
type bookPush struct {
	artifact string
	revision int64
	body     []byte
}

// bookPushes are the states waiting to be pushed, by epic, each replaced by a
// newer one handed off before it lands, and the revision last settled for
// each: pushed, or refused by Folio until the book changes again. logged is
// the failure last logged for each epic, so a retry logs only a new reason.
type bookPushes struct {
	mu      sync.Mutex
	pending map[string]bookPush
	settled map[string]int64
	logged  map[string]string
	wake    chan struct{}
}

func newBookPushes() *bookPushes {
	return &bookPushes{pending: map[string]bookPush{}, settled: map[string]int64{}, logged: map[string]string{},
		wake: make(chan struct{}, 1)}
}

// handOffBooks queues the state of each recorded book whose document the host
// holds at a revision neither settled nor queued: a book with no document
// places nothing, and the hosted page would not draw it. It touches no
// network and never blocks, so a record under stateMu can make it; it runs
// once the record commits, so no revision it queues is one a rollback undoes.
func (s *Service) handOffBooks(c *catalog) {
	queued := false
	for _, epic := range slices.Sorted(maps.Keys(c.books)) {
		b := c.books[epic]
		t, ok := c.snap.Get(epic)
		if !ok || s.books.document(t) == nil {
			continue
		}
		p := s.bookPushes
		p.mu.Lock()
		pending, waiting := p.pending[epic]
		settled, pushed := p.settled[epic]
		if (pushed && settled == b.revision) || (waiting && pending.revision == b.revision) {
			p.mu.Unlock()
			continue
		}
		// Marshalled now, so a later read of the page cannot race the push.
		body, err := json.Marshal(map[string]any{"book": b.page})
		if err != nil {
			p.mu.Unlock()
			s.log.Printf("weft book host=%s: %s revision %d is not pushed to Folio: %v", s.hostID, epic, b.revision, err)
			continue
		}
		artifact, _ := bookSource(t)
		p.pending[epic] = bookPush{artifact: artifact, revision: b.revision, body: body}
		p.mu.Unlock()
		queued = true
	}
	if queued {
		select {
		case s.bookPushes.wake <- struct{}{}:
		default:
		}
	}
}

// pushBooks pushes each queued state to Folio until ctx ends, outside every
// lock, so neither the catalog tick nor a run waits on Folio. A push that
// fails stays queued and is tried again after bookPushRetry, or sooner when a
// newer state is handed off.
func (s *Service) pushBooks(ctx context.Context) {
	var retry <-chan time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.bookPushes.wake:
		case <-retry:
		}
		retry = nil
		if !s.pushPending() {
			retry = time.After(s.bookPushRetry)
		}
	}
}

// pushPending pushes every queued state once, and is whether none is left
// to retry.
func (s *Service) pushPending() bool {
	p := s.bookPushes
	p.mu.Lock()
	pending := maps.Clone(p.pending)
	p.mu.Unlock()
	done := true
	for _, epic := range slices.Sorted(maps.Keys(pending)) {
		push := pending[epic]
		reason, again := s.pushBook(push)
		p.mu.Lock()
		changed := p.logged[epic] != reason
		p.logged[epic] = reason
		if !again {
			p.settled[epic] = push.revision
			if p.pending[epic].revision == push.revision {
				delete(p.pending, epic)
			}
		}
		p.mu.Unlock()
		done = done && !again
		switch {
		case reason == "":
			s.log.Printf("weft book host=%s: pushed %s revision %d to Folio artifact %s", s.hostID, epic, push.revision, push.artifact)
		case again && changed:
			s.log.Printf("weft book host=%s: push of %s revision %d to Folio artifact %s failed, retrying every %s: %s",
				s.hostID, epic, push.revision, push.artifact, s.bookPushRetry, reason)
		case !again:
			s.log.Printf("weft book host=%s: Folio refused %s revision %d for artifact %s; it is pushed again once the book changes: %s",
				s.hostID, epic, push.revision, push.artifact, reason)
		}
	}
	return done
}

// pushBook PUTs the state to its artifact's live state, and is why it did not
// land, or "", and whether it is to be tried again. A refusal of the document
// itself (not a book, unknown artifact, invalid body) holds until the book
// changes; an unreachable Folio, an unreadable or refused token, a rate limit
// and a server error may each clear on their own.
func (s *Service) pushBook(push bookPush) (string, bool) {
	folio := s.cfg.Weft.Folio
	token, err := s.keychainToken("weft.folio.keychain_item", folio.KeychainItem)
	if err != nil {
		return err.Error(), true
	}
	target := folio.Origin + "/api/artifacts/" + url.PathEscape(push.artifact) + "/live"
	req, err := http.NewRequest(http.MethodPut, target, bytes.NewReader(push.body))
	if err != nil {
		return err.Error(), true
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	client := s.folioClient
	if client == nil {
		client = &http.Client{Timeout: folioPushBound}
	}
	resp, err := client.Do(req)
	if err != nil {
		return err.Error(), true
	}
	resp.Body.Close()
	switch code := resp.StatusCode; {
	case code >= 200 && code < 300:
		return "", false
	case code == http.StatusUnauthorized || code == http.StatusForbidden || code == http.StatusTooManyRequests || code >= 500:
		return "PUT " + target + " answered " + resp.Status, true
	default:
		return "PUT " + target + " answered " + resp.Status, false
	}
}
