package weftremote

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/EnderRealm/ticket/v8/pkg/ticket"

	"shuttle/internal/ledger"
	"shuttle/internal/provider/tkconfig"
	"shuttle/internal/sandbox"
)

// Project states and unavailability reasons (weft-service/v2 §5.1).
const (
	projectAvailable   = "available"
	projectEmpty       = "empty"
	projectUnavailable = "unavailable"
)

// v2ProjectID is the contract's project id; a config.yaml entry outside it —
// Root's reserved _root among them — cannot be served as a project. The read
// is still complete, so the entry is left out, and every other project is
// served.
var v2ProjectID = regexp.MustCompile(`^[a-z0-9][a-z0-9-]*$`)

// catalogProject is one project registered in tk's config.yaml, its binding
// in weft.repositories resolved independently of its tickets: a namespace is
// always browsable, and only an available binding names a repository work may
// run in.
type catalogProject struct {
	Name         string
	State        string
	ReasonCode   string
	ReasonDetail string
	// Repository and RepositoryID are empty when the binding names no
	// checkout (no_binding, root_binding): no default working directory is
	// ever substituted for one.
	Repository   string
	RepositoryID string
	Tickets      []*ticket.Ticket
	Revision     int64
	digest       string
	// tkPath is the project's path in tk's config.yaml, which only a bind
	// reads (§5.10).
	tkPath string
}

// catalog is one complete tk read: every registered project with its tickets,
// off one snapshot, and the trial stores read beside it, each once (§11.7).
type catalog struct {
	// store is the local store the read was of, nil in hosted mode, where the
	// read was of the tk server.
	store *ticket.MultiStore
	// snap is nil for a bindingCatalog, which holds no tickets.
	snap     *ticket.Snapshot
	projects []*catalogProject
	byName   map[string]*catalogProject
	trials   trialStores
	// leftOut is every registered name outside v2ProjectID, sorted.
	leftOut []string
	// books is each open book by its epic's id, set once the read is
	// recorded.
	books map[string]*openBook
	// readAt is when tk was read.
	readAt time.Time
	// reports are the stored reports the read's tickets came from, by the
	// report's id, where they were read; nil where none were.
	reports map[string]*reportRecord
	// held is every entry of the notebooks Shuttle holds, as the watch of tk
	// last read them.
	held []*heldEntry
}

// openBook is a book as recorded (§5.9, §6.4): its page and its frontier's
// rows and admissible subset, which its revision was raised on.
type openBook struct {
	revision   int64
	page       map[string]any
	tickets    []map[string]any
	admissible []string
	// outside is every unresolved ticket outside the book a step waits on.
	outside []string
}

// incompleteReadError is a tk read that may not hold every ticket there is.
// The catalog refuses it rather than serve a partial list a client would take
// for the whole one.
type incompleteReadError struct{ diagnostics []string }

func (e *incompleteReadError) Error() string {
	return "tk read is incomplete: " + strings.Join(e.diagnostics, "; ")
}

// readCatalog is one complete tk read. It does not log the projects it leaves
// out: every client request reads through clientCatalog, and the watch poll
// logs them when the set changes.
func (s *Service) readCatalog() (*catalog, error) {
	return s.readCatalogWithin(context.Background())
}

// readCatalogWithin is readCatalog bounded by ctx where the read is of the tk
// server.
func (s *Service) readCatalogWithin(ctx context.Context) (*catalog, error) {
	cfg, err := tkconfig.Load(s.cfg.Paths.TKConfig)
	if err != nil {
		return nil, err
	}
	if cfg.Hosted() {
		snap, err := s.hostedSnapshot(ctx, cfg)
		if err != nil {
			return nil, err
		}
		return s.catalogOf(cfg, nil, snap)
	}
	store := ticket.NewMultiStore(cfg.TicketsRoot())
	snap, err := store.Snapshot()
	if err != nil {
		return nil, err
	}
	if problems := snapshotProblems(snap); len(problems) > 0 {
		return nil, &incompleteReadError{diagnostics: problems}
	}
	return s.catalogOf(cfg, store, snap)
}

// catalogOf is the catalog of cfg's projects with the tickets of snap, a
// complete read of store, or of the tk server where store is nil. A nil snap
// is no tickets read: the projects carry their bindings alone.
func (s *Service) catalogOf(cfg tkconfig.Config, store *ticket.MultiStore, snap *ticket.Snapshot) (*catalog, error) {
	byNamespace := map[string][]*ticket.Ticket{}
	if snap != nil {
		for _, t := range snap.Tickets {
			ns, _ := ticket.ParseNamespacedID(t.ID)
			byNamespace[ns] = append(byNamespace[ns], t)
		}
	}
	homes := homeDirectories()
	c := &catalog{store: store, snap: snap, byName: map[string]*catalogProject{}, trials: trialStores{}, readAt: time.Now(),
		held: s.notebooks.read()}
	for _, name := range cfg.Names() {
		if !v2ProjectID.MatchString(name) {
			c.leftOut = append(c.leftOut, name)
			continue
		}
		p := bindProject(name, s.cfg.Weft.Repositories[name], homes)
		p.tkPath = cfg.Projects[name].Path
		if snap != nil {
			p.Tickets = byNamespace[name]
			ticket.SortByStatusPriorityID(p.Tickets)
			if p.State == projectAvailable && len(p.Tickets) == 0 {
				p.State = projectEmpty
			}
			var err error
			if p.digest, err = projectDigest(p, snap); err != nil {
				return nil, err
			}
		}
		c.projects = append(c.projects, p)
		c.byName[name] = p
	}
	return c, nil
}

// clientCatalog is readCatalog for a client request: every project the read
// leaves out is named in the host's log, so one missing from what the client
// is answered with is never silently dropped.
func (s *Service) clientCatalog() (*catalog, error) {
	c, err := s.readCatalog()
	if err != nil {
		return nil, err
	}
	s.logLeftOut(c)
	return c, nil
}

// logLeftOut names in the host's log each project the read left out, and why.
func (s *Service) logLeftOut(c *catalog) {
	for _, name := range c.leftOut {
		s.log.Printf("weft catalog host=%s: %s registers %q, which is not a project id this contract can serve; it is left out of the catalog",
			s.hostID, s.cfg.Paths.TKConfig, name)
	}
}

// snapshotProblems is why a tk read may not hold every ticket there is, or
// nothing when it is complete.
func snapshotProblems(snap *ticket.Snapshot) []string {
	problems := snap.Diagnostics()
	if !snap.Complete && len(problems) == 0 {
		problems = append(problems, "the snapshot reports itself incomplete")
	}
	return problems
}

// repositoriesKey is shuttle's config.json key that binds each hosted project
// to its checkout. tk's own path for the project is never used as the
// binding; a bind reads it only for the origin it clones (§5.10).
const repositoriesKey = "weft.repositories"

// bindProject resolves a weft.repositories binding to the checkout it names,
// or to the reason it names none.
func bindProject(name, path string, homes []string) *catalogProject {
	p := &catalogProject{Name: name}
	unavailable := func(code, detail string) *catalogProject {
		p.State, p.ReasonCode, p.ReasonDetail = projectUnavailable, code, detail
		return p
	}
	if path == "" {
		return unavailable("no_binding", fmt.Sprintf("%s in shuttle's config.json binds no hosted checkout for %s", repositoriesKey, name))
	}
	if !filepath.IsAbs(path) {
		return unavailable("no_binding", fmt.Sprintf("%s binds %s to %q, which is not an absolute path", repositoriesKey, name, path))
	}
	rootBinding := func(path string) *catalogProject {
		return unavailable("root_binding", fmt.Sprintf("%s binds %s to %s; a binding to / or the home directory names no checkout", repositoriesKey, name, path))
	}
	clean := filepath.Clean(path)
	if clean == "/" || slices.Contains(homes, clean) {
		return rootBinding(clean)
	}
	// An agent can add entries to repos/, so a bound name can be squatted, or
	// swapped for a link elsewhere, after config.json was loaded. The entry is
	// judged as found, before anything is resolved: a link, a non-directory or
	// a foreign owner names no repository, so nothing (archive import included)
	// adopts the place it points.
	info, err := os.Lstat(clean)
	if errors.Is(err, fs.ErrNotExist) {
		p.Repository, p.RepositoryID = clean, sandbox.RepositoryID(clean)
		return unavailable("checkout_missing", fmt.Sprintf("%s, the path %s binds %s to, does not exist on this host", clean, repositoriesKey, name))
	}
	if err != nil {
		return unavailable("not_a_repository", fmt.Sprintf("%s, the path %s binds %s to, cannot be inspected: %v", clean, repositoriesKey, name, err))
	}
	if info.Mode()&fs.ModeSymlink != 0 {
		return unavailable("not_a_repository", fmt.Sprintf("%s, the path %s binds %s to, is a symlink; a hosted checkout is a directory of its own", clean, repositoriesKey, name))
	}
	if !info.IsDir() {
		return unavailable("not_a_repository", fmt.Sprintf("%s, the path %s binds %s to, is not a directory", clean, repositoriesKey, name))
	}
	if !ownedByDaemon(info) {
		return unavailable("not_a_repository", fmt.Sprintf("%s, the path %s binds %s to, is not owned by uid %d, which this host runs as; an agent may have made it",
			clean, repositoriesKey, name, os.Getuid()))
	}
	afterBindingInspected(clean)
	canonical, err := sandbox.CanonicalRepository(clean)
	if errors.Is(err, fs.ErrNotExist) {
		p.Repository, p.RepositoryID = clean, sandbox.RepositoryID(clean)
		return unavailable("checkout_missing", fmt.Sprintf("%s, the path %s binds %s to, does not exist on this host", clean, repositoriesKey, name))
	}
	if err != nil {
		p.Repository, p.RepositoryID = clean, sandbox.RepositoryID(clean)
		return unavailable("not_a_repository", fmt.Sprintf("%s, the path %s binds %s to, cannot be resolved: %v", clean, repositoriesKey, name, err))
	}
	if canonical == "/" || slices.Contains(homes, canonical) {
		return rootBinding(canonical)
	}
	// Each lookup walks the path afresh, so the entry swapped between them is
	// caught by identity: the resolved checkout must be the directory inspected,
	// still a direct child of the bound parent.
	parent, err := sandbox.CanonicalRepository(filepath.Dir(clean))
	resolved, statErr := os.Stat(canonical)
	if err != nil || statErr != nil || !os.SameFile(info, resolved) || filepath.Dir(canonical) != parent {
		return unavailable("not_a_repository", fmt.Sprintf("%s, the path %s binds %s to, resolved to %s, which is not the directory inspected there; it was replaced while being bound",
			clean, repositoriesKey, name, canonical))
	}
	p.Repository, p.RepositoryID = canonical, sandbox.RepositoryID(canonical)
	gitInfo, err := os.Lstat(filepath.Join(canonical, ".git"))
	if err != nil {
		return unavailable("not_a_repository", fmt.Sprintf("%s, the path %s binds %s to, has no .git: it is not a git checkout", canonical, repositoriesKey, name))
	}
	if gitInfo.Mode()&fs.ModeSymlink != 0 || !ownedByDaemon(gitInfo) {
		return unavailable("not_a_repository", fmt.Sprintf("%s/.git, in the path %s binds %s to, is a symlink or not owned by uid %d, which this host runs as; an agent may have made it",
			canonical, repositoriesKey, name, os.Getuid()))
	}
	p.State = projectAvailable
	return p
}

// afterBindingInspected runs between a binding's inspection and its
// resolution; a var so a test can replace the entry in that window.
var afterBindingInspected = func(string) {}

// ownedByDaemon is whether info's file belongs to the uid this process runs as.
func ownedByDaemon(info os.FileInfo) bool {
	st, ok := info.Sys().(*syscall.Stat_t)
	return ok && int(st.Uid) == os.Getuid()
}

// homeDirectories is the user's home as spelled and as resolved.
func homeDirectories() []string {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return nil
	}
	homes := []string{filepath.Clean(home)}
	if canonical, err := sandbox.CanonicalRepository(home); err == nil {
		homes = append(homes, canonical)
	}
	return homes
}

// projectDigest is what catalog_revision is raised on: the binding, and every
// ticket's file content with the graph state tk derives for it, so an epic
// whose child changed elsewhere, or a dep closed in another project, moves the
// digest of the project that shows it. So does a claim lapsing, which writes no
// file.
func projectDigest(p *catalogProject, snap *ticket.Snapshot) (string, error) {
	h := sha256.New()
	fmt.Fprintf(h, "%s\x00%s\x00%s\x00%s\n", p.State, p.ReasonCode, p.ReasonDetail, p.Repository)
	tickets := slices.Clone(p.Tickets)
	slices.SortFunc(tickets, func(a, b *ticket.Ticket) int { return strings.Compare(a.ID, b.ID) })
	for _, t := range tickets {
		doc, err := ticket.Serialize(t)
		if err != nil {
			return "", fmt.Errorf("digest %s: %w", t.ID, err)
		}
		h.Write(doc)
		fmt.Fprintf(h, "\x00%s\x00%t\x00%s", t.Status, snap.IsBlocked(t.ID), ticket.RelationshipIssue(t))
		for _, dep := range qualifiedDeps(t) {
			if d, ok := snap.Get(dep); ok {
				fmt.Fprintf(h, "\x00%s=%s", dep, d.Status)
			}
		}
		if len(claimIneligibility(t)) > 0 {
			h.Write([]byte("\x00claimed"))
		}
		h.Write([]byte{'\n'})
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// recordCatalog raises catalog_revision for every project whose digest moved,
// with its catalog event, revalidates those projects' waiting entries against
// the read (§5.2, §6.3), ends their parked runs whose ticket the read has
// finished (§6.5), then evaluates their retained runs for host-started
// cleanup (§6.8), starting the cleanups that dispatched once it commits, and
// hands each book's state off to be pushed to Folio. The caller holds stateMu
// for writing.
func (s *Service) recordCatalog(c *catalog) error {
	var changes []ledger.WeftChange
	var spawn []string
	err := s.store.WeftTx(func(tx *ledger.WeftTx) error {
		if err := s.recordCatalogTx(tx, c); err != nil {
			return err
		}
		changes, spawn = tx.Changes, tx.Spawn
		return nil
	})
	if err != nil {
		return err
	}
	s.logChanges("", changes)
	s.spawn(spawn)
	s.handOffBooks(c)
	return nil
}

// recordCatalogTx is recordCatalog inside a transaction the caller commits;
// the caller starts what it names in Spawn after the commit.
func (s *Service) recordCatalogTx(tx *ledger.WeftTx, c *catalog) error {
	bindings := make(map[string]ledger.WeftBinding, len(c.projects))
	for _, p := range c.projects {
		bindings[p.Name] = ledger.WeftBinding{Digest: p.digest, RepositoryID: p.RepositoryID, Repository: p.Repository}
	}
	revisions, changed, err := tx.SyncCatalog(bindings)
	if err != nil {
		return err
	}
	for _, p := range c.projects {
		p.Revision = revisions[p.Name]
	}
	if len(changed) > 0 {
		d := s.dispatchConfig(c)
		if err := tx.RevalidateEntries(changed, d); err != nil {
			return err
		}
		if err := tx.EndFinishedParked(changed, c.finished, c.trials.finished); err != nil {
			return err
		}
		if err := tx.CleanFinished(changed, d); err != nil {
			return err
		}
	}
	return s.recordBooksTx(tx, c)
}

// bookArtifactField is the extra field that makes an epic a book's: the Folio
// artifact its page is published as.
const bookArtifactField = "book_artifact"

// bookIssue is why t is the epic of no open book, or "" where it is one: an
// epic carrying book_artifact that is neither done nor closed.
func bookIssue(t *ticket.Ticket) string {
	switch {
	case t.Type != ticket.TypeEpic:
		return "it is a " + string(t.Type) + ", not an epic"
	case t.Status == ticket.StatusDone || t.Status == ticket.StatusClosed:
		return "its epic is " + string(t.Status)
	case strings.TrimSpace(t.Extra[bookArtifactField]) == "":
		return "its epic carries no " + bookArtifactField
	}
	return ""
}

// recordBooksTx raises the revision of each open book whose page or frontier
// moved, each ticket judged against the runs and entries tx holds after the
// rest of the record, and keeps every book on the read at its revision. Its
// document and notebook entries are the ones the host already holds: nothing
// here reads Folio or a notebook.
func (s *Service) recordBooksTx(tx *ledger.WeftTx, c *catalog) error {
	v := &catalogView{catalog: c, runs: map[string][]*ledger.WeftRun{}}
	var err error
	if v.entries, err = tx.PendingEntries(); err != nil {
		return err
	}
	frontier := c.snap.Frontier()
	entries := s.notebooks.read()
	c.books = map[string]*openBook{}
	for _, epic := range c.snap.Tickets {
		if bookIssue(epic) != "" {
			continue
		}
		for _, t := range c.snap.Children(epic.ID) {
			if v.runs[t.ID], err = tx.WeftRuns(t.ID); err != nil {
				return err
			}
		}
		tickets := c.epicFrontier(frontier, epic.ID)
		b := &openBook{}
		b.tickets, b.admissible = v.frontierRows(tickets)
		b.page, b.outside = c.bookPage(epic, s.books.document(epic), entries, tickets, v.runs)
		c.books[epic.ID] = b
	}
	waitsOn(c, c.books)
	digests := map[string]string{}
	for epic, b := range c.books {
		if digests[epic], err = bookDigest(b); err != nil {
			return err
		}
	}
	revisions, err := tx.SyncBooks(digests)
	if err != nil {
		return err
	}
	for epic, b := range c.books {
		b.revision = revisions[epic]
		b.page["revision"], b.page["read_at"] = b.revision, formatTime(c.readAt)
	}
	return nil
}

// bookDigest is what a book's revision is raised on: its page as joined, less
// what moves with no change in what it is joined from, and its frontier's
// ticket ids in order, each one's eligibility, and the admissible list.
func bookDigest(b *openBook) (string, error) {
	type row struct {
		ID          any `json:"id"`
		Eligibility any `json:"eligibility"`
	}
	rows := make([]row, 0, len(b.tickets))
	for _, t := range b.tickets {
		rows = append(rows, row{ID: t["id"], Eligibility: t["eligibility"]})
	}
	doc, err := json.Marshal([]any{rows, b.admissible, pageDigest(b.page)})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(doc)
	return hex.EncodeToString(sum[:]), nil
}

// finished is §6.8's trigger as this read has it: the ticket testing, done or
// closed through pkg/ticket. A ticket not found, or one of a project tk does
// not register, is no trigger.
func (c *catalog) finished(id string) bool {
	t := c.lookup(id)
	return t != nil && resolved(t)
}

// failed is whether the ticket reads, as this read has it, as a Fail leaves
// one: what keeps a landed run's waiting cleanup once its ticket is no longer
// finished (§6.8).
func (c *catalog) failed(id string) bool {
	t := c.lookup(id)
	return t != nil && failedTest(t)
}

// lookup is the ticket in this read, nil where it is not found or is of a
// project tk does not register.
func (c *catalog) lookup(id string) *ticket.Ticket {
	project, _ := ticket.ParseNamespacedID(id)
	if c.byName[project] == nil {
		return nil
	}
	t, _ := c.snap.Get(id)
	return t
}

// syncCatalog is one pass of the host watching tk. It reads from Folio each
// book document it does not hold yet, and every notebook the host holds,
// before taking the lock, so the record, and every record after it, joins the
// books with them.
func (s *Service) syncCatalog() (*catalog, error) {
	c, err := s.readCatalog()
	if err != nil {
		return nil, err
	}
	s.fetchBookDocuments(c)
	s.readNotebooks(c.readAt)
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	return c, s.recordCatalog(c)
}

// catalogView is a catalog read with the host state its tickets are judged
// against, all at one as_of.
type catalogView struct {
	*catalog
	runs     map[string][]*ledger.WeftRun
	entries  map[string]ledger.WeftEntryRef
	capacity ledger.WeftCapacity
	asOf     int64
}

func (s *Service) readCatalogView() (*catalogView, error) {
	c, err := s.clientCatalog()
	if err != nil {
		return nil, err
	}
	if c.reports, err = s.reportRecords(c.snap.Tickets); err != nil {
		return nil, err
	}
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	if err := s.recordCatalog(c); err != nil {
		return nil, err
	}
	v := &catalogView{catalog: c, runs: map[string][]*ledger.WeftRun{}}
	runs, err := s.store.QueryWeftRuns(ledger.WeftRunQuery{Host: true})
	if err != nil {
		return nil, err
	}
	for _, run := range runs {
		v.runs[run.Ticket] = append(v.runs[run.Ticket], run)
	}
	if v.entries, err = s.store.WeftPendingEntries(); err != nil {
		return nil, err
	}
	if v.capacity, err = s.store.WeftCapacity(); err != nil {
		return nil, err
	}
	if v.asOf, err = s.store.WeftAsOf(); err != nil {
		return nil, err
	}
	return v, nil
}

func (s *Service) catalogError(w http.ResponseWriter, err error) {
	var incomplete *incompleteReadError
	if !errors.As(err, &incomplete) {
		s.v2Internal(w, err)
		return
	}
	// The v2 error codes have no partial-read refusal; malformed with a 500 is
	// this service's internal-error answer, and the message names every file
	// and namespace tk could not read.
	s.log.Printf("weft catalog host=%s: refused: %v", s.hostID, err)
	s.v2Error(w, http.StatusInternalServerError, "malformed",
		"host "+s.hostID+" refuses to serve a partial catalog: "+err.Error())
}

func (s *Service) handleProjects(w http.ResponseWriter) {
	v, err := s.readCatalogView()
	if err != nil {
		s.catalogError(w, err)
		return
	}
	projects := make([]map[string]any, 0, len(v.projects))
	for _, p := range v.projects {
		var reason, repository, repositoryID any
		if p.ReasonCode != "" {
			reason = map[string]any{"code": p.ReasonCode, "detail": p.ReasonDetail}
		}
		if p.Repository != "" {
			repository, repositoryID = p.Repository, p.RepositoryID
		}
		counts := map[string]int{"backlog": 0, "ready": 0, "open": 0, "testing": 0, "done": 0, "closed": 0, "epics": 0}
		for _, t := range p.Tickets {
			if _, ok := counts[string(t.Status)]; ok {
				counts[string(t.Status)]++
			}
			if t.Type == ticket.TypeEpic {
				counts["epics"]++
			}
		}
		projects = append(projects, map[string]any{
			"project": p.Name, "state": p.State, "reason": reason,
			"repository_id": repositoryID, "repository": repository,
			"catalog_revision": p.Revision, "counts": counts,
		})
	}
	s.read(w, v.asOf, map[string]any{"projects": projects})
}

func (s *Service) handleCatalogTickets(w http.ResponseWriter, project string) {
	if project == "" {
		s.v2Error(w, http.StatusBadRequest, "malformed", "GET /v2/tickets requires ?project=")
		return
	}
	v, err := s.readCatalogView()
	if err != nil {
		s.catalogError(w, err)
		return
	}
	p := v.byName[project]
	if p == nil {
		s.v2Error(w, http.StatusNotFound, "project_not_found", project+" is not registered on host "+s.hostID)
		return
	}
	rows := make([]map[string]any, 0, len(p.Tickets))
	for _, t := range p.Tickets {
		rows = append(rows, v.ticketRow(p, t))
	}
	s.read(w, v.asOf, map[string]any{"project": p.Name, "catalog_revision": p.Revision, "tickets": rows})
}

func (s *Service) handleCatalogTicket(w http.ResponseWriter, id string) {
	project, slug, _ := strings.Cut(id, "/")
	v, err := s.readCatalogView()
	if err != nil {
		s.catalogError(w, err)
		return
	}
	p := v.byName[project]
	t, ok := v.snap.Get(id)
	if p == nil || slug == "" || strings.Contains(slug, "/") || !ok {
		s.v2Error(w, http.StatusNotFound, "ticket_not_found", id+" was not found on host "+s.hostID)
		return
	}
	s.read(w, v.asOf, map[string]any{"ticket": v.ticketDetail(p, t)})
}

// ticketDetail is one ticket as GET /v2/tickets/{project}/{slug} reads it:
// its catalog row with its sections, its notes count and its runs.
func (v *catalogView) ticketDetail(p *catalogProject, t *ticket.Ticket) map[string]any {
	row := v.ticketRow(p, t)
	description, _, acceptance, _ := ticket.BodySections(t.Body)
	row["description"] = nullableText(strings.TrimSpace(description))
	row["acceptance"] = nullableText(strings.TrimSpace(acceptance))
	row["notes_total"] = len(t.Notes)
	runIDs := []string{}
	for _, run := range v.runs[t.ID] {
		runIDs = append(runIDs, run.ID)
	}
	row["runs"] = runIDs
	return row
}

// ticketRow is one catalog entry (§5.2): the ticket in whatever status it
// holds, with why it is or is not eligible beside it.
func (v *catalogView) ticketRow(p *catalogProject, t *ticket.Ticket) map[string]any {
	ns, _ := ticket.ParseNamespacedID(t.ID)
	var parent, branch, question, runRef, entryRef any
	if t.Parent != "" {
		parent = ticket.QualifyRef(ns, t.Parent)
	}
	if t.Branch != "" {
		branch = t.Branch
	}
	if q := strings.TrimSpace(t.Extra[ticket.QuestionField]); q != "" {
		question = q
	}
	// A dep that does not resolve has no status to show; it still blocks,
	// and eligibility names it.
	deps := []map[string]any{}
	for _, dep := range qualifiedDeps(t) {
		if d, ok := v.snap.Get(dep); ok {
			deps = append(deps, map[string]any{"id": dep, "status": string(d.Status)})
		}
	}
	runs := v.runs[t.ID]
	if len(runs) > 0 {
		runRef = v2RunRef(runs[0])
	}
	entry, hasEntry := v.entries[t.ID]
	if hasEntry {
		entryRef = map[string]any{"entry_id": entry.ID, "kind": entry.Kind, "state": entry.State}
	}
	reasons := v.ineligibility(p, t, runs, entry, hasEntry)
	state := "eligible"
	if len(reasons) > 0 {
		state = "ineligible"
	}
	// §5.9: a coding ticket, an epic included, carries empty steps and no
	// machine whatever tk holds; a strict client refuses one that carries them.
	kind, how, commands, machine := ticket.WorkflowCoding, []string{}, []string{}, any(nil)
	if isGeneric(t) {
		kind = ticket.WorkflowGeneric
		how, commands = append(how, t.How...), append(commands, t.Commands...)
		if m := strings.TrimSpace(t.Machine); m != "" {
			machine = m
		}
	}
	return map[string]any{
		"id": t.ID, "project": p.Name, "title": t.Title, "status": string(t.Status),
		"type": string(t.Type), "priority": t.Priority, "updated": formatTime(t.Updated),
		"parent": parent, "deps": deps, "blocked": v.snap.IsBlocked(t.ID), "branch": branch,
		"question": question, "eligibility": map[string]any{"state": state, "reasons": reasons},
		"run": runRef, "entry": entryRef, "criteria_count": criteriaCount(t),
		"last_test": lastTest(t), "attachments": attachments(t),
		"workflow_kind": string(kind), "how": how, "commands": commands, "machine": machine, "observer": v.observerRow(t),
		"report": v.reportRow(t),
	}
}

// isGeneric is whether the ticket is served as generic (§5.9): tk holds it
// generic and it is not an epic, which is always a coding ticket.
func isGeneric(t *ticket.Ticket) bool {
	return t.Type != ticket.TypeEpic && ticket.WorkflowKindOf(t) == ticket.WorkflowGeneric
}

// attachments are the ticket's pictures as tk holds them, less any whose link
// is outside §5.6's shape: tk takes a scheme in any case, and a client that
// decodes strictly would refuse the whole listing for one not spelled https.
func attachments(t *ticket.Ticket) []map[string]any {
	served := []map[string]any{}
	for _, a := range ticket.Attachments(t) {
		if strings.HasPrefix(a.Link, "https://") {
			served = append(served, map[string]any{"id": a.ID, "role": string(a.Role), "link": a.Link})
		}
	}
	return served
}

// criteriaCount is how many acceptance criteria tk parses from the ticket.
func criteriaCount(t *ticket.Ticket) int {
	return len(ticket.ParseCriteria(ticket.AcceptanceCriteria(t.Body)))
}

// lastTest is the last test standing on the ticket (§5.5), nil where none
// does.
func lastTest(t *ticket.Ticket) any {
	row := ticket.LastTest(t)
	if row == nil {
		return nil
	}
	checks := make([]string, 0, len(row.Checks))
	for _, c := range row.Checks {
		checks = append(checks, c.Text)
	}
	// tk stamps At itself; a row it did not write reads as the zero instant.
	at, _ := time.Parse(time.RFC3339, row.At)
	return map[string]any{
		"result": string(row.Result), "checks": checks, "note": nullableText(row.Note), "at": formatTime(at),
	}
}

// ineligibility lists why the host would not launch the ticket. What tk says
// about the ticket — its status, its kind, its criteria, its graph — comes
// first, read through pkg/ticket's own rules; what the host holds for it — a
// run, an entry, a retained branch — is only named once tk would let it
// launch, so a done ticket reads done rather than as the run that finished
// it. A project with no usable checkout makes every one of its tickets
// ineligible.
func (v *catalogView) ineligibility(p *catalogProject, t *ticket.Ticket, runs []*ledger.WeftRun, entry ledger.WeftEntryRef, hasEntry bool) []map[string]any {
	reasons := tkIneligibility(v.snap, t)
	add := func(code, detail string) {
		reasons = append(reasons, map[string]any{"code": code, "detail": detail})
	}
	if len(reasons) == 0 {
		for _, run := range runs {
			switch run.Phase {
			case ledger.WeftPhaseQueued:
				add("run_in_flight", "run "+run.ID+" is starting")
			case ledger.WeftPhaseRunning:
				add("run_in_flight", "run "+run.ID+" is running")
			case ledger.WeftPhaseParked:
				add("run_in_flight", "run "+run.ID+" is parked on a question")
			case ledger.WeftPhaseSettling:
				add("run_in_flight", "run "+run.ID+" is landing")
			}
		}
		if hasEntry {
			detail := "entry " + entry.ID + " is waiting to dispatch"
			if entry.State == "archiving" {
				detail = "entry " + entry.ID + " is archiving its prior run"
			}
			add("entry_waiting", detail)
		}
		for _, run := range runs {
			if run.Origin == ledger.WeftOriginHosted && run.Phase == ledger.WeftPhaseEnded &&
				run.Disposition != ledger.WeftDispositionArchived && !run.Freed() {
				add("prior_run", "run "+run.ID+" retains branch "+run.Branch+"; start it fresh")
				break
			}
		}
		// A run's own agent may hold the claim: what the host holds says more.
		if len(reasons) == 0 {
			reasons = append(reasons, claimIneligibility(t)...)
		}
	}
	if p.State == projectUnavailable {
		add("project_unavailable", p.ReasonDetail)
	}
	return reasons
}

// tkIneligibility is what tk itself says against launching the ticket — its
// status, its kind, its acceptance criteria, its graph — read through
// pkg/ticket's own rules.
func tkIneligibility(snap *ticket.Snapshot, t *ticket.Ticket) []map[string]any {
	reasons := []map[string]any{}
	add := func(code, detail string) {
		reasons = append(reasons, map[string]any{"code": code, "detail": detail})
	}
	if t.Status != ticket.StatusReady && t.Status != ticket.StatusOpen {
		add("status", string(t.Status))
	}
	if t.Type == ticket.TypeEpic {
		add("epic", "an epic is a container; launch its tickets")
	}
	if isGeneric(t) {
		add("generic", "a generic ticket is worked by a person or an event, not by a run")
	}
	// A ticket with no criteria has no contract for a run to be held to. Its
	// status or kind, where either already refuses it, is the reason to show;
	// criteria that are all unverifiable are still a contract.
	if len(reasons) == 0 && criteriaCount(t) == 0 {
		add("no_acceptance_criteria", "the ticket declares no acceptance criteria; add them before it can run")
	}
	if snap.IsBlocked(t.ID) {
		named := false
		for _, dep := range qualifiedDeps(t) {
			d, ok := snap.Get(dep)
			switch {
			case !ok:
				add("dependency_unresolved", dep+" does not resolve")
			case !resolved(d):
				add("dependency_unresolved", dep+" is "+string(d.Status))
			default:
				continue
			}
			named = true
		}
		if !named {
			add("dependency_unresolved", "a dependency does not resolve")
		}
	}
	// A parent relationship tk cannot place is a relationship to resolve
	// before the work is automatically runnable, as tk's frontier treats it.
	if issue := ticket.RelationshipIssue(t); issue != "" {
		add("dependency_unresolved", issue)
	}
	return reasons
}

// claimIneligibility is what a live tk claim says against starting a run on
// the ticket: tk's ready and frontier leave a claimed ticket out. The code is
// the nearest the contract declares, since clients refuse one it does not. It
// is held against a new launch or frontier entry alone: an answer, resume or
// fresh entry continues a run whose own agent may hold the claim.
func claimIneligibility(t *ticket.Ticket) []map[string]any {
	c := ticket.ReportClaim(t, time.Now())
	if c == nil || !c.Live {
		return nil
	}
	return []map[string]any{{"code": "run_in_flight",
		"detail": fmt.Sprintf("%s on %s holds a tk claim on it until %s", c.Owner, c.Machine, formatTime(c.Expires))}}
}

// tkEligibility is tk's reasons with the project's unavailability: what a
// launch is refused ticket_not_eligible for, and dispatch invalidates on.
func tkEligibility(snap *ticket.Snapshot, p *catalogProject, t *ticket.Ticket) []map[string]any {
	reasons := tkIneligibility(snap, t)
	if p.State == projectUnavailable {
		reasons = append(reasons, map[string]any{"code": "project_unavailable", "detail": p.ReasonDetail})
	}
	return reasons
}

// frontier is tk's frontier for the project in tk's order (§6.4) — what
// `tk frontier --project` lists — each ticket with its eligibility, and the
// admissible subset in the same order.
func (v *catalogView) frontier(p *catalogProject) ([]map[string]any, []string) {
	var mine []*ticket.Ticket
	for _, t := range v.snap.Frontier() {
		if ns, _ := ticket.ParseNamespacedID(t.ID); ns == p.Name {
			mine = append(mine, t)
		}
	}
	ticket.SortByPriorityID(mine)
	return v.frontierRows(mine)
}

// epicFrontier is tk's frontier with the epic as parent, across namespaces,
// in tk's order — what `tk frontier --parent` lists — narrowed from frontier,
// the whole store's. A ticket of a namespace the catalog does not serve is
// left out: it names no repository a run could start in.
func (c *catalog) epicFrontier(frontier []*ticket.Ticket, epic string) []*ticket.Ticket {
	member := map[string]bool{}
	for _, child := range c.snap.Children(epic) {
		member[child.ID] = true
	}
	var mine []*ticket.Ticket
	for _, t := range frontier {
		if ns, _ := ticket.ParseNamespacedID(t.ID); member[t.ID] && c.byName[ns] != nil {
			mine = append(mine, t)
		}
	}
	ticket.SortByPriorityID(mine)
	return mine
}

// frontierRows is each frontier ticket as the preview lists it, with its
// eligibility, and the admissible subset in the same order.
func (v *catalogView) frontierRows(tickets []*ticket.Ticket) ([]map[string]any, []string) {
	rows, admissible := []map[string]any{}, []string{}
	for _, t := range tickets {
		ns, _ := ticket.ParseNamespacedID(t.ID)
		row := v.ticketRow(v.byName[ns], t)
		rows = append(rows, map[string]any{"id": t.ID, "title": t.Title, "eligibility": row["eligibility"]})
		if row["eligibility"].(map[string]any)["state"] == "eligible" {
			admissible = append(admissible, t.ID)
		}
	}
	return rows, admissible
}

// qualifiedDeps is the ticket's deps as the qualified ids tk resolves them to.
func qualifiedDeps(t *ticket.Ticket) []string {
	ns, _ := ticket.ParseNamespacedID(t.ID)
	deps := make([]string, 0, len(t.Deps))
	for _, dep := range t.Deps {
		deps = append(deps, ticket.QualifyRef(ns, dep))
	}
	return deps
}
