package encoder

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"google.golang.org/protobuf/encoding/protowire"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/bored-engineer/icekube/internal/batch"
	kschema "github.com/bored-engineer/icekube/internal/schema"
)

var podGVK = schema.GroupVersionKind{Version: "v1", Kind: "Pod"}

func podEncoder(t *testing.T) *BatchEncoder {
	t.Helper()
	typ := DefaultProtoRegistry[podGVK]
	iceSchema, err := kschema.TranslateOpenAPIV3Doc(openAPIFor(t, podGVK, typ), podGVK)
	if err != nil {
		t.Fatal(err)
	}
	enc, err := NewBatchEncoder(iceSchema, DescriptorForGVK(podGVK))
	if err != nil {
		t.Fatal(err)
	}
	enc.SetGVK(podGVK)
	return enc
}

// variedPods returns pods of which each sets columns that others leave out.
func variedPods() []*corev1.Pod {
	var pods []*corev1.Pod
	for i := range 40 {
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: types.UID(fmt.Sprint("u", i)), ResourceVersion: "1"}}
		if i%2 == 0 {
			pod.Labels = map[string]string{"b": "2", "a": "1", "c": ""}
		}
		if i%3 == 0 {
			pod.Spec.NodeName = "node"
			pod.Spec.SecurityContext = &corev1.PodSecurityContext{SupplementalGroups: []int64{int64(i), 0}}
		}
		if i%5 == 1 {
			grace := int64(0)
			pod.Spec.TerminationGracePeriodSeconds = &grace
			pod.Spec.Volumes = []corev1.Volume{
				{Name: "x", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{Items: []corev1.KeyToPath{{Key: "k"}}}}},
				{Name: "y", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "s"}}},
			}
		}
		if i%7 >= 5 {
			pod.Spec.Containers = []corev1.Container{{Name: "one"}, {
				Name:          "two",
				Args:          []string{"", "arg"},
				LivenessProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Port: intstr.FromInt32(80)}}},
			}}
			pod.Status.StartTime = &metav1.Time{Time: time.Unix(1_700_000_000, 0)}
		}
		pods = append(pods, pod)
	}
	return pods
}

// Columns that a row leaves out are only filled later on, which must not depend on the rows
// around it.
func TestMixedRowsKeepTheirColumns(t *testing.T) {
	for _, contentTypes := range [][]string{
		{batch.ContentTypeProtobuf},
		{batch.ContentTypeProtobuf, batch.ContentTypeProtobuf, "", batch.ContentTypeJSON},
		{"", batch.ContentTypeJSON, batch.ContentTypeProtobuf},
	} {
		t.Run(fmt.Sprintf("%q", contentTypes), func(t *testing.T) {
			var mixed, wanted []batch.Event
			for i, pod := range variedPods() {
				raw, err := json.Marshal(pod)
				if err != nil {
					t.Fatal(err)
				}
				ev := batch.Event{UID: string(pod.UID), ResourceVersion: "1", Op: batch.OpAdded, ContentType: batch.ContentTypeJSON, Raw: raw}
				contentType := contentTypes[i%len(contentTypes)]
				if contentType == "" {
					ev.Raw = nil
				}
				wanted = append(wanted, ev)
				if contentType == batch.ContentTypeProtobuf {
					ev.ContentType = contentType
					if ev.Raw, err = pod.Marshal(); err != nil {
						t.Fatal(err)
					}
				}
				mixed = append(mixed, ev)
			}
			enc := podEncoder(t)
			now := time.Now()
			var rows [2][]byte
			for i, events := range [][]batch.Event{mixed, wanted} {
				rec, err := enc.Encode("c", now, events)
				if err != nil {
					t.Fatal(err)
				}
				defer rec.Release()
				for i, column := range rec.Columns() {
					checkLengths(t, rec.ColumnName(i), column, len(events))
				}
				if rows[i], err = rec.MarshalJSON(); err != nil {
					t.Fatal(err)
				}
			}
			var got, want []map[string]any
			if err := errors.Join(json.Unmarshal(rows[0], &got), json.Unmarshal(rows[1], &want)); err != nil {
				t.Fatal(err)
			}
			for i := range want {
				if diff := firstDifference(fmt.Sprintf("row %d", i), got[i], want[i]); diff != "" {
					t.Error(diff)
				}
			}
		})
	}
}

// checkLengths checks that all columns below arr have as many values as arr needs.
func checkLengths(t *testing.T, path string, arr arrow.Array, n int) {
	t.Helper()
	if arr.Len() != n {
		t.Fatalf("%s has %d values, want %d", path, arr.Len(), n)
	}
	switch arr := arr.(type) {
	case *array.Struct:
		for i := range arr.NumField() {
			checkLengths(t, path+"."+arr.DataType().(*arrow.StructType).Field(i).Name, arr.Field(i), n)
		}
	case *array.Map:
		n := int(arr.Offsets()[arr.Len()])
		checkLengths(t, path+".key", arr.Keys(), n)
		checkLengths(t, path+".value", arr.Items(), n)
	case *array.List:
		checkLengths(t, path+"[]", arr.ListValues(), int(arr.Offsets()[arr.Len()]))
	}
}

func TestUnknownProtoFields(t *testing.T) {
	marshal := func(m interface{ Marshal() ([]byte, error) }) []byte {
		raw, err := m.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	message := func(num protowire.Number, content []byte) []byte {
		return protowire.AppendBytes(protowire.AppendTag(nil, num, protowire.BytesType), content)
	}
	unknown := message(2000, []byte("new"))
	pod := marshal(&corev1.Pod{Spec: corev1.PodSpec{NodeName: "n"}})
	container := marshal(&corev1.Container{Name: "c"})
	for name, tc := range map[string]struct {
		raw     []byte
		lenient bool // whether it can be decoded without RejectUnknownFields
	}{
		"top level":   {bytes.Join([][]byte{pod, unknown}, nil), true},
		"nested":      {message(2, unknown), true},
		"list":        {message(2, message(2, append(container, unknown...))), true},
		"field twice": {append(pod, pod...), false},
	} {
		t.Run(name, func(t *testing.T) {
			encode := func(enc *BatchEncoder) error {
				rec, err := enc.Encode("c", time.Now(), []batch.Event{{UID: "u", ResourceVersion: "1", Op: batch.OpAdded, ContentType: batch.ContentTypeProtobuf, Raw: tc.raw}})
				if err == nil {
					rec.Release()
				}
				return err
			}
			enc := podEncoder(t)
			if err := encode(enc); (err == nil) != tc.lenient || (err != nil && !errors.Is(err, ErrNeedsJSON)) {
				t.Errorf("lenient: %v", err)
			}
			enc.RejectUnknownFields()
			if err := encode(enc); !errors.Is(err, ErrNeedsJSON) {
				t.Errorf("got %v, want ErrNeedsJSON", err)
			}
		})
	}
}
