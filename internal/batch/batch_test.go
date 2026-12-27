package batch

import "testing"

func TestBufferCoalescing(t *testing.T) {
	buf := NewBuffer(true, 1024*1024)
	buf.Add(Event{UID: "u1", ResourceVersion: "10", Op: OpAdded, Raw: []byte(`{"a":1}`)})
	buf.Add(Event{UID: "u1", ResourceVersion: "11", Op: OpModified, Raw: []byte(`{"a":2}`)})
	buf.Add(Event{UID: "u2", ResourceVersion: "12", Op: OpAdded, Raw: []byte(`{"b":1}`)})
	buf.Add(Event{UID: "u2", ResourceVersion: "13", Op: OpDeleted, Raw: []byte(`{"b":1}`)})

	if buf.Len() != 2 {
		t.Fatalf("expected 2 coalesced events, got %d", buf.Len())
	}
	if buf.LastRV() != "13" {
		t.Fatalf("expected LastRV=13, got %q", buf.LastRV())
	}

	drained := buf.Drain()
	if len(drained) != 2 {
		t.Fatalf("expected 2 drained events, got %d", len(drained))
	}
	if drained[0].UID != "u1" || drained[0].Op != OpModified || ParseRV(drained[0].ResourceVersion) != 11 {
		t.Fatalf("unexpected drained[0]: %+v", drained[0])
	}
	if drained[1].UID != "u2" || drained[1].Op != OpDeleted || ParseRV(drained[1].ResourceVersion) != 13 {
		t.Fatalf("unexpected drained[1]: %+v", drained[1])
	}
	if buf.Len() != 0 {
		t.Fatalf("expected empty buffer after Drain")
	}
}

func TestOpaqueCursorSurvivesCoalescing(t *testing.T) {
	for _, bookmark := range []bool{true, false} {
		b := NewBuffer(true, 1024)
		if bookmark {
			b.SetBookmarkRV("opaque")
		} else {
			b.Add(Event{UID: "u", ResourceVersion: "opaque"})
		}
		b.Add(Event{UID: "u", ResourceVersion: "10"})
		b.Drain()
		if !b.Opaque() || b.LastRV() != "10" {
			t.Fatalf("lost opaque token, bookmark=%v", bookmark)
		}
	}
}
