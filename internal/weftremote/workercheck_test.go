package weftremote

import (
	"maps"
	"slices"
	"testing"
)

// The checker reads exactly the events weft-worker/v2's streams are read for.
func TestWorkerEventsAreTheHandlers(t *testing.T) {
	r := &segmentStream{land: true}
	handled := r.v2Handlers()
	maps.Copy(handled, r.reconcileHandlers())
	maps.Copy(handled, r.maintenanceHandlers())
	want, got := slices.Sorted(maps.Keys(handled)), slices.Sorted(maps.Keys(workerEvents))
	if !slices.Equal(got, want) {
		t.Fatalf("workerEvents = %v, want the handlers' %v", got, want)
	}
}
