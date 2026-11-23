package bytesutil

import (
	"strconv"
	"strings"
	"testing"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/fasttime"
)

func TestBoundedStringMatcher(t *testing.T) {
	// One small table fits. The other key sizes must share the same budget.
	limit := int64(4 * matchSlotBytes(0))
	var used int64
	var calls int
	m := NewBoundedStringMatcher(func(s string) bool {
		calls++
		return s == "yes"
	}, func(delta int64) bool {
		if used+delta > limit {
			return false
		}
		used += delta
		if used < 0 {
			t.Fatal("released more space than reserved")
		}
		return true
	})

	buf := []byte("yes")
	if !m.Match(ToUnsafeString(buf)) {
		t.Fatal("unexpected mismatch")
	}
	buf[0] = 'x'
	if !m.Match("yes") || calls != 1 || used != limit {
		t.Fatal("expected a cache hit on the saved key")
	}
	for _, s := range []string{"one", "two", "three"} {
		if m.Match(s) || m.Match(s) {
			t.Fatalf("unexpected match for %q", s)
		}
	}
	if calls != 4 {
		t.Fatal("negative results were not cached")
	}
	long := strings.Repeat("x", 33)
	for _, s := range []string{"full", long, "full", long} {
		if m.Match(s) {
			t.Fatalf("unexpected match for %q", s)
		}
	}
	if calls != 8 || used != limit {
		t.Fatal("expected correct uncached results at capacity")
	}

	// Keep one live key and reclaim the other slots. A miss must trigger
	// cleanup even if growth has already been refused.
	for i := range m.tables[0].Load().slots {
		e := m.tables[0].Load().slots[i].Load()
		if e.s != "yes" {
			e.lastAccess.Store(0)
		}
	}
	m.lastCleanupTime.Store(0)
	if m.Match("full") || m.Match("full") || !m.Match("yes") || calls != 9 {
		t.Fatal("expected both retained and new hits after expiry")
	}
	m.removeExpired(fasttime.UnixTimestamp() + 1)
	if used != 0 {
		t.Fatalf("expired table retained %d bytes", used)
	}
}

func TestBoundedStringMatcherGrowth(t *testing.T) {
	oldMaxLen := *internStringMaxLen
	*internStringMaxLen = 513
	t.Cleanup(func() { *internStringMaxLen = oldMaxLen })
	var used int64
	m := NewBoundedStringMatcher(func(s string) bool { return len(s)%2 == 0 }, func(delta int64) bool {
		used += delta
		return true
	})
	for _, n := range []int{0, 32, 33, 128, 129, 512, 513} {
		s := strings.Repeat("a", n)
		old := used
		if m.Match(s) != (n%2 == 0) || used == 0 {
			t.Fatalf("unexpected match or budget for length %d", n)
		}
		if used < old {
			t.Fatal("unexpected refund during growth")
		}
	}
	s := strings.Repeat("a", 514)
	prev := used
	if m.Match(s) != (len(s)%2 == 0) || used != prev {
		t.Fatal("over-length key changed the budget")
	}
	for i := range 128 {
		s := strconv.Itoa(i)
		if m.Match(s) != (len(s)%2 == 0) {
			t.Fatalf("unexpected result for %q", s)
		}
	}
	old := m.tables[0].Load()
	if len(old.slots) <= 4 {
		t.Fatal("table did not grow")
	}
	// Keep exactly one entry and verify that shrinking refunds the freed capacity.
	var keep *matchResult
	for j := range old.slots {
		if e := old.slots[j].Load(); e != nil {
			if keep == nil {
				keep = e
			} else {
				e.lastAccess.Store(0)
			}
		}
	}
	before := used
	m.removeExpired(1)
	current := m.tables[0].Load()
	_, found := current.find(keep.s, keep.hash)
	if found != keep || len(current.slots) != 4 || used != before-int64(uint64(len(old.slots)-4)*matchSlotBytes(0)) {
		t.Fatal("unexpected live entry or size after shrinking the table")
	}
	m.removeExpired(fasttime.UnixTimestamp() + 1)
	if used != 0 {
		t.Fatalf("expected all reservations to be released; got %d", used)
	}
}
