package collector

import (
	"testing"
	"time"

	"github.com/uptriva/k8s-connector/internal/model"
)

func newTestEventsCollector() *EventsCollector {
	return NewEventsCollector(nil, "test", time.Minute, false)
}

func ev(uid, reason string, count int32) model.Event {
	return model.Event{UID: uid, Reason: reason, Count: count, Object: "Pod/x", Namespace: "default"}
}

func TestFreshPassesNewEvents(t *testing.T) {
	c := newTestEventsCollector()
	out := c.fresh([]model.Event{ev("a", "Failed", 1), ev("b", "BackOff", 1)})
	if len(out) != 2 {
		t.Errorf("fresh() kept %d, want 2 new events", len(out))
	}
}

func TestFreshSuppressesUnchangedCount(t *testing.T) {
	c := newTestEventsCollector()
	c.fresh([]model.Event{ev("a", "Failed", 3)})
	out := c.fresh([]model.Event{ev("a", "Failed", 3)})
	if len(out) != 0 {
		t.Errorf("unchanged count re-emitted %d events, want 0", len(out))
	}
}

func TestFreshPassesIncreasedCount(t *testing.T) {
	c := newTestEventsCollector()
	c.fresh([]model.Event{ev("a", "Failed", 1)})
	out := c.fresh([]model.Event{ev("a", "Failed", 4)})
	if len(out) != 1 {
		t.Errorf("increased count kept %d, want 1", len(out))
	}
}

func TestFreshSuppressesDecreasedCount(t *testing.T) {
	c := newTestEventsCollector()
	c.fresh([]model.Event{ev("a", "Failed", 5)})
	out := c.fresh([]model.Event{ev("a", "Failed", 2)})
	if len(out) != 0 {
		t.Errorf("decreased count re-emitted, want suppression")
	}
}

func TestFreshFallbackKeyWithoutUID(t *testing.T) {
	c := newTestEventsCollector()
	e1 := model.Event{UID: "", Namespace: "ns", Object: "Pod/p", Reason: "Failed", Count: 1}
	c.fresh([]model.Event{e1})
	e2 := model.Event{UID: "", Namespace: "ns", Object: "Pod/p", Reason: "Failed", Count: 1}
	if out := c.fresh([]model.Event{e2}); len(out) != 0 {
		t.Error("fallback key failed: same event re-emitted")
	}
	e3 := model.Event{UID: "", Namespace: "ns", Object: "Pod/other", Reason: "Failed", Count: 1}
	if out := c.fresh([]model.Event{e3}); len(out) != 1 {
		t.Error("fallback key wrong: different object suppressed")
	}
}

func TestFreshEvictionReset(t *testing.T) {
	c := newTestEventsCollector()
	c.seen = map[string]int32{}
	for i := 0; i < maxEventDedupeEntries+1; i++ {
		c.seen[string(rune(i))] = 1
	}
	out := c.fresh([]model.Event{ev("new", "Failed", 1)})
	if len(out) != 1 {
		t.Error("event lost during eviction reset")
	}
	if len(c.seen) > 100 {
		t.Errorf("seen map not reset: %d entries", len(c.seen))
	}
}
