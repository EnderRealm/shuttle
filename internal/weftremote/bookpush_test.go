package weftremote

import (
	"context"
	"maps"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/EnderRealm/ticket/v8/pkg/ticket"
)

const bookArtifact = "839fa46734d042f9"

// startPushing runs the host's pusher, as Serve does, until the test ends.
func (b *bookHost) startPushing() {
	ctx, cancel := context.WithCancel(context.Background())
	b.t.Cleanup(cancel)
	go b.service.pushBooks(ctx)
}

// waitPushes waits until Folio has taken n pushes, and is every push so far.
func (b *bookHost) waitPushes(n int) []livePush {
	b.t.Helper()
	var pushes []livePush
	waitFor(b.t, func() bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		pushes = slices.Clone(b.pushes)
		return len(pushes) >= n
	})
	return pushes
}

// withoutReadAt is the book less when tk was read for it, which every read
// moves.
func withoutReadAt(book map[string]any) map[string]any {
	book = maps.Clone(book)
	delete(book, "read_at")
	return book
}

// A book's state is pushed to its artifact's live state as GET serves it,
// once for each revision: a tick with no change pushes nothing, and a step's
// change pushes the new revision.
func TestBookStatePushedOnChange(t *testing.T) {
	b := newBookStudio(t)
	b.child("weft/by-hand-0002", ticket.StatusReady, 2, generic)
	b.child("loom/coding-0003", ticket.StatusReady, 2)
	b.publish(bookEpic, bookArtifact, "Book", bookDoc(bookEpic, []string{"weft/by-hand-0002", "loom/coding-0003"}))
	b.startPushing()
	b.tick()

	first := b.waitPushes(1)[0]
	served := b.book(bookEpic)
	if first.path != "/api/artifacts/"+bookArtifact+"/live" || first.code != http.StatusOK {
		t.Fatalf("push = %s answered %d, want the artifact's live state", first.path, first.code)
	}
	if !reflect.DeepEqual(withoutReadAt(first.book), withoutReadAt(served)) {
		t.Fatalf("pushed book = %v, want GET's %v", first.book, served)
	}

	// No change: nothing is queued, so nothing is pushed.
	b.tick()
	b.tick()
	b.bookPushesPending(0)

	b.child("loom/coding-0003", ticket.StatusBacklog, 2)
	b.tick()
	b.tick()
	pushes := b.waitPushes(2)
	changed := b.book(bookEpic)
	if len(pushes) != 2 || pushes[1].book["revision"] != served["revision"].(float64)+1 || pushes[1].book["revision"] != changed["revision"] {
		t.Fatalf("pushes after tk's edit = %v, want one more at revision %v", pushes, served["revision"].(float64)+1)
	}
	if got := stepsOf(pushes[1].book)["loom/coding-0003"]["state"]; got != stepBacklog {
		t.Fatalf("pushed step state = %v, want %s", got, stepBacklog)
	}
	b.tick()
	b.bookPushesPending(0)
	b.mu.Lock()
	n := len(b.pushes)
	b.mu.Unlock()
	if n != 2 {
		t.Fatalf("%d pushes, want 2", n)
	}
}

// bookPushesPending holds the host to n states queued for Folio.
func (b *bookHost) bookPushesPending(n int) {
	b.t.Helper()
	p := b.service.bookPushes
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.pending) != n {
		queued := map[string]int64{}
		for epic, push := range p.pending {
			queued[epic] = push.revision
		}
		b.t.Fatalf("%d pushes queued, want %d: revisions %v", len(p.pending), n, queued)
	}
}

// tickWithin is n passes of the host watching tk, each of which must end
// within five seconds.
func (b *bookHost) tickWithin(n int) {
	b.t.Helper()
	ticked := make(chan error, 1)
	go func() {
		for range n {
			if _, err := b.service.syncCatalog(); err != nil {
				ticked <- err
				return
			}
		}
		ticked <- nil
	}()
	select {
	case err := <-ticked:
		if err != nil {
			b.t.Fatal(err)
		}
	case <-time.After(5 * time.Duration(n) * time.Second):
		b.t.Fatal("the watch's tick waited on Folio")
	}
}

// A push Folio holds or fails delays neither the watch's tick nor a run; it
// is tried again, and the state that lands is the book's latest.
func TestBookPushFailureDoesNotBlock(t *testing.T) {
	b := newBookStudio(t)
	b.child("weft/by-hand-0002", ticket.StatusReady, 2, generic)
	b.child("loom/coding-0003", ticket.StatusReady, 2)
	b.publish(bookEpic, bookArtifact, "Book", bookDoc(bookEpic, []string{"weft/by-hand-0002", "loom/coding-0003"}))
	arrived, release := make(chan struct{}, 1), make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	b.mu.Lock()
	b.answer = func() int {
		arrived <- struct{}{}
		<-release
		return http.StatusServiceUnavailable
	}
	b.mu.Unlock()
	b.service.bookPushRetry = 20 * time.Millisecond
	b.startPushing()
	b.tickWithin(1)
	select {
	case <-arrived:
	case <-time.After(5 * time.Second):
		t.Fatal("no push reached Folio")
	}

	// Folio holds the push: the watch still ticks, and a run still starts.
	b.tickWithin(3)
	run := b.runTo("loom/coding-0003", "hold")
	b.tick()
	latest := b.book(bookEpic)
	if got := stepsOf(latest)["loom/coding-0003"]; got["state"] != stepRunning || got["run"] != run {
		t.Fatalf("step while Folio holds the push = %v, want run %s running", got, run)
	}

	// Folio fails the held push, then takes the next.
	b.mu.Lock()
	b.answer = nil
	b.mu.Unlock()
	once.Do(func() { close(release) })
	var pushes []livePush
	waitFor(t, func() bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		pushes = slices.Clone(b.pushes)
		return len(pushes) > 0 && pushes[len(pushes)-1].code == http.StatusOK
	})
	if pushes[0].code != http.StatusServiceUnavailable {
		t.Fatalf("first push answered %d, want the 503 Folio failed it with", pushes[0].code)
	}
	landed := pushes[len(pushes)-1].book
	if landed["revision"] != latest["revision"] || stepsOf(landed)["loom/coding-0003"]["state"] != stepRunning {
		t.Fatalf("landed revision %v, step %v; want revision %v with the run running", landed["revision"],
			stepsOf(landed)["loom/coding-0003"], latest["revision"])
	}
	if !strings.Contains(b.logs.String(), "push of "+bookEpic+" revision 0 to Folio artifact "+bookArtifact+" failed, retrying") {
		t.Fatalf("the failed push is not in the host log:\n%s", b.logs.String())
	}
	b.release("loom/coding-0003")
}
