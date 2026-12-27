package k8s

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"

	"github.com/bored-engineer/icekube/internal/batch"
	"github.com/bored-engineer/icekube/internal/encoder"
)

func protoEnvelope(t *testing.T, msg interface{ Marshal() ([]byte, error) }) []byte {
	t.Helper()
	raw, err := msg.Marshal()
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	unk := runtime.Unknown{Raw: raw, ContentType: batch.ContentTypeProtobuf}
	env, err := unk.Marshal()
	if err != nil {
		t.Fatalf("marshal envelope: %v", err)
	}
	return append(bytes.Clone(encoder.ProtoMagicPrefix), env...)
}

func testPod(uid, rv string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: uid, UID: types.UID(uid), ResourceVersion: rv}}
}

type seenEvent struct{ uid, rv, op string }

func collect(out *[]seenEvent) func(batch.Event) error {
	return func(ev batch.Event) error {
		*out = append(*out, seenEvent{ev.UID, ev.ResourceVersion, ev.Op})
		return nil
	}
}

func TestDecodeProtoListPageTypedList(t *testing.T) {
	remaining := int64(7)
	list := &corev1.PodList{
		ListMeta: metav1.ListMeta{ResourceVersion: "100", Continue: "next", RemainingItemCount: &remaining},
		Items:    []corev1.Pod{*testPod("a", "90"), *testPod("b", "95")},
	}
	var got []seenEvent
	rv, cont, err := decodeProtoListPage(protoEnvelope(t, list), collect(&got))
	if err != nil {
		t.Fatalf("decodeProtoListPage: %v", err)
	}
	if rv != "100" || cont != "next" {
		t.Fatalf("got rv=%q continue=%q", rv, cont)
	}
	if want := []seenEvent{{"a", "90", batch.OpList}, {"b", "95", batch.OpList}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("got items %v, want %v", got, want)
	}
}

func TestReadProtoWatchListForwardsChangesBeforeBookmark(t *testing.T) {
	var stream bytes.Buffer
	send := func(eventType string, pod *corev1.Pod) {
		frame, err := (&metav1.WatchEvent{Type: eventType, Object: runtime.RawExtension{Raw: protoEnvelope(t, pod)}}).Marshal()
		if err != nil {
			t.Fatalf("marshal WatchEvent: %v", err)
		}
		_ = binary.Write(&stream, binary.BigEndian, uint32(len(frame)))
		stream.Write(frame)
	}
	send("ADDED", testPod("a", "90"))
	send("MODIFIED", testPod("a", "95"))
	send("DELETED", testPod("a", "99"))
	bookmark := testPod("", "100")
	bookmark.Annotations = map[string]string{metav1.InitialEventsAnnotationKey: "true"}
	send("BOOKMARK", bookmark)

	var got []seenEvent
	rv, err := readProtoWatchList(&stream, collect(&got))
	if err != nil || rv != "100" {
		t.Fatalf("rv=%q err=%v", rv, err)
	}
	want := []seenEvent{{"a", "90", batch.OpList}, {"a", "95", batch.OpModified}, {"a", "99", batch.OpDeleted}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestWatchListIdleTimeout(t *testing.T) {
	const event = `{"type":"ADDED","object":{"metadata":{"uid":"a","resourceVersion":"90"}}}` + "\n"
	for name, tc := range map[string]struct {
		body      string
		noHeaders bool
		wantErr   bool
	}{
		"headers withheld falls back to List": {noHeaders: true},
		"nothing sent falls back to List":     {body: "", wantErr: false},
		"stalls midway":                       {body: event, wantErr: true},
	} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if !tc.noHeaders {
					_, _ = w.Write([]byte(tc.body))
					w.(http.Flusher).Flush()
				}
				<-r.Context().Done()
			}))
			defer srv.Close()

			c, err := NewStreamClient(&rest.Config{Host: srv.URL}, true)
			if err != nil {
				t.Fatalf("NewStreamClient: %v", err)
			}
			c.listPageTimeout = 100 * time.Millisecond

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			var got []seenEvent
			_, ok, err := c.WatchList(ctx, schema.GroupVersionResource{Version: "v1", Resource: "pods"}, collect(&got))
			if ctx.Err() != nil {
				t.Fatal("WatchList did not time out on its own")
			}
			if tc.wantErr != errors.Is(err, context.DeadlineExceeded) || ok != tc.wantErr {
				t.Fatalf("ok=%v err=%v", ok, err)
			}
		})
	}
}

func TestBusyWatchListHasAbsoluteDeadline(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for {
			if _, err := w.Write([]byte(`{"type":"MODIFIED","object":{"metadata":{"uid":"x","resourceVersion":"1"}}}`)); err != nil {
				return
			}
			w.(http.Flusher).Flush()
			select {
			case <-r.Context().Done():
				return
			case <-time.After(5 * time.Millisecond):
			}
		}
	}))
	defer srv.Close()
	c, err := NewStreamClient(&rest.Config{Host: srv.URL}, true)
	if err != nil {
		t.Fatal(err)
	}
	c.listPageTimeout = 80 * time.Millisecond
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var got []seenEvent
	gvr := schema.GroupVersionResource{Version: "v1", Resource: "pods"}
	_, _, err = c.WatchList(ctx, gvr, collect(&got))
	if !errors.Is(err, ErrWatchListIncomplete) || len(got) < 2 {
		t.Fatalf("got %d events, err=%v", len(got), err)
	}
	if _, supported, err := c.WatchList(ctx, gvr, collect(&got)); supported || err != nil {
		t.Fatalf("did not fallback: %v %v", supported, err)
	}
}

func TestReadProtoWatchRejectsOversizedFrame(t *testing.T) {
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], maxProtoWatchFrameBytes+1)
	if _, err := readProtoWatchList(bytes.NewReader(hdr[:]), func(batch.Event) error { return nil }); err == nil {
		t.Fatalf("expected error for oversized watchlist proto frame")
	}
	if err := readProtoWatchStream(bytes.NewReader(hdr[:]), func(batch.Event) error { return nil }, nil); err == nil {
		t.Fatalf("expected error for oversized watch proto frame")
	}
}

func TestReadJSONWatchRejectsMalformedObject(t *testing.T) {
	malformed := `{"type":"ADDED","object":"not-an-object"}` + "\n"
	if err := readJSONWatchStream(bytes.NewBufferString(malformed), func(batch.Event) error { return nil }, nil); err == nil {
		t.Fatalf("expected error for malformed json watch object")
	}
	if _, err := readJSONWatchList(bytes.NewBufferString(malformed), func(batch.Event) error { return nil }); err == nil {
		t.Fatalf("expected error for malformed json watchlist object")
	}
}

func TestMissingResourceVersionRejected(t *testing.T) {
	list := &corev1.PodList{Items: []corev1.Pod{*testPod("a", "90")}}
	if _, _, err := decodeProtoListPage(protoEnvelope(t, list), func(batch.Event) error { return nil }); err == nil {
		t.Fatalf("expected error for protobuf list missing resourceVersion")
	}
	bm := `{"type":"BOOKMARK","object":{"metadata":{"annotations":{"k8s.io/initial-events-end":"true"}}}}` + "\n"
	if _, err := readJSONWatchList(bytes.NewBufferString(bm), func(batch.Event) error { return nil }); err == nil {
		t.Fatalf("expected error for json watchlist end bookmark missing resourceVersion")
	}
}

func TestRejectInconsistentPages(t *testing.T) {
	for name, second := range map[string]string{
		"duplicate across pages":  `{"metadata":{"resourceVersion":"10"},"items":[{"metadata":{"uid":"first","resourceVersion":"9"}}]}`,
		"cursor changed":          `{"metadata":{"resourceVersion":"11"},"items":[]}`,
		"token repeated":          `{"metadata":{"resourceVersion":"10","continue":"again"},"items":[]}`,
		"missing object revision": `{"metadata":{"resourceVersion":"10"},"items":[{"metadata":{"uid":"a"}}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Get("continue") == "" {
					_, _ = w.Write([]byte(`{"metadata":{"resourceVersion":"10","continue":"again"},"items":[{"metadata":{"uid":"first","resourceVersion":"9"}}]}`))
					return
				}
				_, _ = w.Write([]byte(second))
			}))
			defer srv.Close()
			c, err := NewStreamClient(&rest.Config{Host: srv.URL}, true)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			if _, err := c.ListAll(ctx, schema.GroupVersionResource{Version: "v1", Resource: "pods"}, func(batch.Event) error { return nil }); err == nil || ctx.Err() != nil {
				t.Fatalf("expected validation failure, got %v", err)
			}
		})
	}
}

func TestRejectUnknownWatchEventTypes(t *testing.T) {
	for _, kind := range []string{"", "UNEXPECTED"} {
		frame, err := (&metav1.WatchEvent{Type: kind, Object: runtime.RawExtension{Raw: protoEnvelope(t, testPod("u", "7"))}}).Marshal()
		if err != nil {
			t.Fatal(err)
		}
		data := binary.BigEndian.AppendUint32(nil, uint32(len(frame)))
		data = append(data, frame...)
		json := `{"type":"` + kind + `","object":{"metadata":{"uid":"u","resourceVersion":"7"}}}`
		reject := func(ev batch.Event) error { t.Fatalf("unexpected delivery: %v", ev); return nil }
		_, protoErr := readProtoWatchList(bytes.NewReader(data), reject)
		_, jsonErr := readJSONWatchList(strings.NewReader(json), reject)
		for name, err := range map[string]error{
			"protobuf list": protoErr, "JSON list": jsonErr,
			"protobuf watch": readProtoWatchStream(bytes.NewReader(data), reject, nil),
			"JSON watch":     readJSONWatchStream(strings.NewReader(json), reject, nil),
		} {
			if err == nil || !strings.Contains(err.Error(), "unexpected watch event type") {
				t.Errorf("%s kind %q: %v", name, kind, err)
			}
		}
	}
}

func TestAvailabilityRequiresSourceFailure(t *testing.T) {
	for _, err := range []error{context.DeadlineExceeded, errors.New("decode error"), &HTTPError{StatusCode: 403}, &HTTPError{StatusCode: 429}} {
		if IsUnavailable(err) {
			t.Errorf("unsafe stale cleanup for %v", err)
		}
	}
	for _, err := range []error{transportFailure(context.DeadlineExceeded), &HTTPError{StatusCode: 404}, &HTTPError{StatusCode: 503}} {
		if !IsUnavailable(err) {
			t.Errorf("missed source failure: %v", err)
		}
	}
}

func TestWatchErrorRejectsPartialStatus(t *testing.T) {
	for _, code := range []int32{404, 410, 500} {
		valid, err := (&metav1.Status{Code: code}).Marshal()
		if err != nil {
			t.Fatal(err)
		}
		for _, op := range []string{"watch", "watchlist"} {
			for _, proto := range []bool{true, false} {
				data := append(bytes.Clone(valid), 0xff)
				if !proto {
					data = []byte(fmt.Sprintf(`{"code":%d,"reason":[]}`, code))
				}
				err := watchError(op, data, proto)
				var he *HTTPError
				if err == nil || errors.Is(err, ErrGone) || errors.As(err, &he) || IsUnavailable(err) {
					t.Fatalf("partial %s status %d proto=%v returned %v", op, code, proto, err)
				}
				data = valid
				if !proto {
					data = []byte(fmt.Sprintf(`{"code":%d}`, code))
				}
				err = watchError(op, data, proto)
				if errors.Is(err, ErrGone) != (code == 410) || IsUnavailable(err) != (code != 410) {
					t.Fatalf("valid %s status %d proto=%v returned %v", op, code, proto, err)
				}
			}
		}
	}
}
