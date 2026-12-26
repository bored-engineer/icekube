package encoder

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/bored-engineer/icekube/internal/batch"
	kschema "github.com/bored-engineer/icekube/internal/schema"
)

// podEvents returns an encoder for the full Pod schema and n equal pods, both as
// protobuf and as JSON.
func podEvents(t testing.TB, n int) (*BatchEncoder, map[string][]batch.Event) {
	t.Helper()
	gvk := schema.GroupVersionKind{Version: "v1", Kind: "Pod"}
	sc, err := kschema.TranslateOpenAPIV3Doc(openAPIFor(t, gvk, reflect.TypeFor[corev1.Pod]()), gvk)
	if err != nil {
		t.Fatal(err)
	}
	enc, err := NewBatchEncoder(sc, DescriptorForGVK(gvk))
	if err != nil {
		t.Fatal(err)
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "web-1", Namespace: "default", Labels: map[string]string{"app": "web"}},
		Spec: corev1.PodSpec{NodeName: "node", Containers: []corev1.Container{{
			Name: "web", Image: "web:1", Env: []corev1.EnvVar{{Name: "A", Value: "1"}, {Name: "B", Value: "2"}},
		}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}},
	}
	events := make(map[string][]batch.Event)
	add := func(contentType string, raw []byte, err error) {
		if err != nil {
			t.Fatal(err)
		}
		for range n {
			events[contentType] = append(events[contentType], batch.Event{UID: "u", ResourceVersion: "1", Op: batch.OpAdded, ContentType: contentType, Raw: raw})
		}
	}
	raw, err := pod.Marshal()
	add(batch.ContentTypeProtobuf, raw, err)
	raw, err = json.Marshal(pod)
	add(batch.ContentTypeJSON, raw, err)
	return enc, events
}

// Arrow's nested builders construct their whole type on every call of Type, which
// once took 95% of the encoding time. A row needs far fewer allocations than that.
func TestRowsDoNotRebuildTypes(t *testing.T) {
	const rows = 200
	enc, events := podEvents(t, rows+1)
	for contentType, evs := range events {
		allocs := func(n int) float64 {
			return testing.AllocsPerRun(3, func() {
				rec, err := enc.Encode("c", time.Now(), evs[:n])
				if err != nil {
					t.Fatal(err)
				}
				rec.Release()
			})
		}
		// The difference leaves out the cost of setting up the builders.
		if perRow := (allocs(rows+1) - allocs(1)) / rows; perRow > 500 {
			t.Errorf("%s: %.0f allocations per row", contentType, perRow)
		} else {
			t.Logf("%s: %.0f allocations per row", contentType, perRow)
		}
	}
}

func BenchmarkEncodePods(b *testing.B) {
	const rows = 1000
	enc, events := podEvents(b, rows)
	for contentType, evs := range events {
		b.Run(contentType, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				rec, err := enc.Encode("c", time.Now(), evs)
				if err != nil {
					b.Fatal(err)
				}
				rec.Release()
			}
			b.ReportMetric(float64(rows*b.N)/b.Elapsed().Seconds(), "rows/s")
		})
	}
}
