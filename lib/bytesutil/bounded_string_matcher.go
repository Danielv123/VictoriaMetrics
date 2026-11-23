package bytesutil

import (
	"hash/maphash"
	"math"
	"math/bits"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/fasttime"
)

// BoundedStringMatcher caches results within a caller-supplied memory budget.
type BoundedStringMatcher struct {
	matchFunc       func(string) bool
	adjustSize      func(int64) bool
	lastCleanupTime atomic.Uint64
	mu              sync.Mutex // serializes table growth and expiry
	tables          [(bits.UintSize - 4) / 2]atomic.Pointer[matchTable]
}

type matchTable struct {
	slots []atomic.Pointer[matchResult]
}

type matchResult struct {
	s          string
	hash       uint64
	lastAccess atomic.Uint64
	ok         bool
}

var matcherHashSeed = maphash.MakeSeed()

// NewBoundedStringMatcher creates a matcher for a deterministic matchFunc.
// adjustSize reserves space before a table grows and refunds space on expiry.
// The caller releases outstanding reservations when it discards the matcher.
func NewBoundedStringMatcher(matchFunc func(string) bool, adjustSize func(int64) bool) *BoundedStringMatcher {
	m := &BoundedStringMatcher{matchFunc: matchFunc, adjustSize: adjustSize}
	m.lastCleanupTime.Store(fasttime.UnixTimestamp())
	return m
}

// Match returns matchFunc(s), including when the cache is full.
func (m *BoundedStringMatcher) Match(s string) bool {
	if isSkipCache(s) {
		return m.matchFunc(s)
	}
	// Separate tables for keys up to 32, 128, 512, ... bytes keep short keys cheap.
	class := 0
	if len(s) > 32 {
		class = (bits.Len(uint(len(s)-1)) - 4) / 2
	}
	h := maphash.String(matcherHashSeed, s)
	ct := fasttime.UnixTimestamp()
	t := m.tables[class].Load()
	slot, e := t.find(s, h)
	if e != nil {
		if e.lastAccess.Load()+10 < ct {
			e.lastAccess.Store(ct)
		}
		return e.ok
	}

	ok := m.matchFunc(s)
	if needCleanup(&m.lastCleanupTime, ct) {
		m.removeExpired(ct - uint64(cacheExpireDuration.Seconds()))
		t = m.tables[class].Load()
		slot, e = t.find(s, h)
	}
	if slot == nil && e == nil {
		t = m.grow(class, t)
		slot, _ = t.find(s, h)
	}
	if slot != nil {
		// s can refer to a temporary byte slice. Only the winning insert is retained.
		e := &matchResult{s: strings.Clone(s), hash: h, ok: ok}
		e.lastAccess.Store(ct)
		slot.CompareAndSwap(nil, e)
	}
	return ok
}

// find returns either an empty slot or the matching entry. Bound the cost of
// a miss even when the table is full and the owner refuses to grow it.
func (t *matchTable) find(s string, h uint64) (*atomic.Pointer[matchResult], *matchResult) {
	if t != nil {
		idx := h
		step := h>>32 | 1
		for range min(8, len(t.slots)) {
			slot := &t.slots[idx&uint64(len(t.slots)-1)]
			e := slot.Load()
			if e == nil {
				return slot, nil
			}
			if e.s == s {
				return nil, e
			}
			idx += step
		}
	}
	return nil, nil
}

func (m *BoundedStringMatcher) grow(class int, old *matchTable) *matchTable {
	// Concurrent misses can return their results while another goroutine resizes.
	if !m.mu.TryLock() {
		return nil
	}
	defer m.mu.Unlock()
	if t := m.tables[class].Load(); t != old {
		return t
	}
	n := 0
	if old != nil {
		n = len(old.slots)
	}
	size := max(4, 2*n)
	delta := int64(size - n)
	slotBytes := matchSlotBytes(class)
	if slotBytes > math.MaxInt64/uint64(delta) || !m.adjustSize(delta*int64(slotBytes)) {
		return nil
	}
	return m.replaceTable(class, old, size, 0)
}

// Reserve the slot, the result object and space for an owned key up to the
// size class limit. Inserts into different slots need no shared byte counter.
func matchSlotBytes(class int) uint64 {
	keyBytes := uint64(1) << (5 + 2*class)
	// Allow for rounding of the result allocation and the table header.
	return keyBytes + uint64(unsafe.Sizeof(matchResult{})+unsafe.Sizeof(atomic.Pointer[matchResult]{})) + 16
}

func (m *BoundedStringMatcher) removeExpired(deadline uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i := range m.tables {
		old := m.tables[i].Load()
		if old == nil {
			continue
		}
		live, expired := 0, 0
		for j := range old.slots {
			if e := old.slots[j].Load(); e != nil {
				if e.lastAccess.Load() < deadline {
					expired++
				} else {
					live++
				}
			}
		}
		if expired == 0 {
			continue
		}
		size := 0
		if live > 0 {
			// Leave space for new results after expiry.
			size = min(len(old.slots), max(4, 1<<bits.Len(uint(live)*2-1)))
		}
		m.replaceTable(i, old, size, deadline)
		if size < len(old.slots) {
			m.adjustSize(-int64(uint64(len(old.slots)-size) * matchSlotBytes(i)))
		}
	}
}

// A match overlapping a resize may insert into the old table. It still
// returns the same result and the old table is released when the call returns.
func (m *BoundedStringMatcher) replaceTable(class int, old *matchTable, size int, deadline uint64) *matchTable {
	var t *matchTable
	if size > 0 {
		t = &matchTable{slots: make([]atomic.Pointer[matchResult], size)}
		if old != nil {
			for i := range old.slots {
				e := old.slots[i].Load()
				if e != nil && e.lastAccess.Load() >= deadline {
					if slot, _ := t.find(e.s, e.hash); slot != nil {
						slot.Store(e)
					}
				}
			}
		}
	}
	m.tables[class].Store(t)
	return t
}
