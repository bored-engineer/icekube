package encoder

import (
	"encoding/json"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	"github.com/bored-engineer/icekube/internal/batch"
	kschema "github.com/bored-engineer/icekube/internal/schema"
)

const podTestOpenAPI = `{
  "components": {
    "schemas": {
      "io.k8s.apimachinery.pkg.apis.meta.v1.Time": {
        "type": "string",
        "format": "date-time"
      },
      "io.k8s.apimachinery.pkg.apis.meta.v1.ObjectMeta": {
        "type": "object",
        "properties": {
          "name": { "type": "string" },
          "namespace": { "type": "string" },
          "uid": { "type": "string" },
          "resourceVersion": { "type": "string" },
          "creationTimestamp": { "$ref": "#/components/schemas/io.k8s.apimachinery.pkg.apis.meta.v1.Time" },
          "labels": {
            "type": "object",
            "additionalProperties": { "type": "string" }
          }
        }
      },
      "io.k8s.api.core.v1.Pod": {
        "type": "object",
        "x-kubernetes-group-version-kind": [
          { "group": "", "version": "v1", "kind": "Pod" }
        ],
        "properties": {
          "metadata": { "$ref": "#/components/schemas/io.k8s.apimachinery.pkg.apis.meta.v1.ObjectMeta" },
          "spec": {
            "type": "object",
            "properties": {
              "nodeName": { "type": "string" },
              "volumes": {
                "type": "array",
                "items": {
                  "type": "object",
                  "properties": {
                    "name": { "type": "string" },
                    "secret": {
                      "type": "object",
                      "properties": {
                        "secretName": { "type": "string" }
                      }
                    }
                  }
                }
              }
            }
          },
          "status": {
            "type": "object",
            "properties": {
              "phase": { "type": "string" }
            }
          }
        }
      }
    }
  }
}`

func TestEncodePodProtobufAndJSON(t *testing.T) {
	gvk := schema.GroupVersionKind{Group: "", Version: "v1", Kind: "Pod"}
	iceSchema, err := kschema.TranslateOpenAPIV3Doc([]byte(podTestOpenAPI), gvk)
	if err != nil {
		t.Fatalf("TranslateOpenAPIV3Doc: %v", err)
	}

	enc, err := NewBatchEncoder(iceSchema, DescriptorForGVK(gvk))
	if err != nil {
		t.Fatalf("NewBatchEncoder: %v", err)
	}

	now := time.Date(2026, 12, 25, 22, 0, 0, 0, time.UTC)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "nginx-abc",
			Namespace:         "default",
			UID:               types.UID("uid-12345"),
			ResourceVersion:   "999",
			CreationTimestamp: metav1.NewTime(now),
			Labels:            map[string]string{"app": "nginx"},
		},
		Spec: corev1.PodSpec{
			NodeName: "node-1",
			Volumes: []corev1.Volume{
				{
					Name: "creds",
					VolumeSource: corev1.VolumeSource{
						Secret: &corev1.SecretVolumeSource{SecretName: "my-secret"},
					},
				},
			},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
		},
	}

	protoRaw, err := pod.Marshal()
	if err != nil {
		t.Fatalf("pod.Marshal: %v", err)
	}

	uid, rv, err := ExtractObjectMetaFromProto(protoRaw)
	if err != nil {
		t.Fatalf("ExtractObjectMetaFromProto: %v", err)
	}
	if uid != "uid-12345" || rv != "999" {
		t.Fatalf("got uid=%q rv=%q, want uid=uid-12345 rv=999", uid, rv)
	}

	jsonRaw, err := json.Marshal(pod)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}

	events := []batch.Event{
		{
			UID:             uid,
			ResourceVersion: rv,
			Op:              batch.OpAdded,
			ContentType:     batch.ContentTypeProtobuf,
			Raw:             protoRaw,
		},
		{
			UID:             "uid-12345",
			ResourceVersion: "1000",
			Op:              batch.OpModified,
			ContentType:     batch.ContentTypeJSON,
			Raw:             jsonRaw,
		},
	}

	rec, err := enc.Encode("prod-us-east", now, events)
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	defer rec.Release()

	if rec.NumRows() != 2 {
		t.Fatalf("expected 2 rows, got %d", rec.NumRows())
	}

	// Verify both Protobuf row (0) and JSON row (1) produced identical decoded K8s fields.
	schemaArrow := rec.Schema()
	clusterCol := rec.Column(schemaArrow.FieldIndices(kschema.ColCluster)[0]).(*array.String)
	specCol := rec.Column(schemaArrow.FieldIndices("spec")[0]).(*array.Struct)
	statusCol := rec.Column(schemaArrow.FieldIndices("status")[0]).(*array.Struct)
	metaCol := rec.Column(schemaArrow.FieldIndices("metadata")[0]).(*array.Struct)

	for row := 0; row < 2; row++ {
		if got := clusterCol.Value(row); got != "prod-us-east" {
			t.Fatalf("row %d cluster=%q", row, got)
		}
		specType := specCol.DataType().(*arrow.StructType)
		nodeName := specCol.Field(specType.FieldIndices("nodeName")[0]).(*array.String).Value(row)
		if nodeName != "node-1" {
			t.Fatalf("row %d spec.nodeName=%q, want node-1", row, nodeName)
		}
		// Verify inline VolumeSource -> volumes[0].secret.secretName decoded identically for Protobuf and JSON.
		volsCol := specCol.Field(specType.FieldIndices("volumes")[0]).(*array.List)
		start, end := volsCol.ValueOffsets(row)
		if end-start != 1 {
			t.Fatalf("row %d expected 1 volume, got %d", row, end-start)
		}
		volStruct := volsCol.ListValues().(*array.Struct)
		volType := volStruct.DataType().(*arrow.StructType)
		secretStruct := volStruct.Field(volType.FieldIndices("secret")[0]).(*array.Struct)
		secretName := secretStruct.Field(0).(*array.String).Value(int(start))
		if secretName != "my-secret" {
			t.Fatalf("row %d spec.volumes[0].secret.secretName=%q, want my-secret", row, secretName)
		}
		phase := statusCol.Field(0).(*array.String).Value(row)
		if phase != "Running" {
			t.Fatalf("row %d status.phase=%q, want Running", row, phase)
		}
		metaType := metaCol.DataType().(*arrow.StructType)
		nameIdx := metaType.FieldIndices("name")[0]
		if got := metaCol.Field(nameIdx).(*array.String).Value(row); got != "nginx-abc" {
			t.Fatalf("row %d metadata.name=%q, want nginx-abc", row, got)
		}
	}
}

func TestBuildProtoDescriptorConcurrentAndPackedSlice(t *testing.T) {
	// Reset cache to exercise concurrent cold-build under -race.
	descCacheMu.Lock()
	clear(descCache)
	descCacheMu.Unlock()

	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			d := BuildProtoDescriptor(reflect.TypeOf(corev1.Pod{}))
			if d == nil || len(d.Fields) == 0 {
				t.Errorf("expected non-empty Pod descriptor")
			}
		}()
	}
	wg.Wait()

	// Verify packed repeated int64 (SupplementalGroups) unpacks properly from Protobuf wire bytes.
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p1", UID: types.UID("u1"), ResourceVersion: "1"},
		Spec: corev1.PodSpec{
			SecurityContext: &corev1.PodSecurityContext{
				SupplementalGroups: []int64{1000, 2000, 3000},
			},
		},
	}
	raw, err := pod.Marshal()
	if err != nil {
		t.Fatalf("pod.Marshal: %v", err)
	}
	parsed, err := parseProtoMessage(raw, BuildProtoDescriptor(reflect.TypeOf(corev1.Pod{})), false)
	if err != nil {
		t.Fatalf("parseProtoMessage: %v", err)
	}
	specMap := parsed["spec"].(map[string]any)
	scMap := specMap["securityContext"].(map[string]any)
	groups := scMap["supplementalGroups"].([]any)
	if len(groups) != 3 || groups[0].(int64) != 1000 || groups[1].(int64) != 2000 || groups[2].(int64) != 3000 {
		t.Fatalf("expected unpacked supplementalGroups [1000 2000 3000], got %v", groups)
	}
}

func TestOpaqueVersionsPreserveOrder(t *testing.T) {
	sc, err := kschema.TranslateOpenAPIV3Doc([]byte(podTestOpenAPI), schema.GroupVersionKind{Version: "v1", Kind: "Pod"})
	if err != nil {
		t.Fatal(err)
	}
	enc, err := NewBatchEncoder(sc, nil)
	if err != nil {
		t.Fatal(err)
	}
	enc.ResumeOpaqueClock(100)
	rec, err := enc.Encode("a", time.UnixMicro(99), []batch.Event{{UID: "x", ResourceVersion: "aaa", Op: batch.OpAdded}, {UID: "x", ResourceVersion: "bbb", Op: batch.OpDeleted}})
	if err != nil {
		t.Fatal(err)
	}
	defer rec.Release()
	ts := rec.Column(rec.Schema().FieldIndices(kschema.ColTS)[0]).(*array.Timestamp)
	if ts.Value(0) != 101 || ts.Value(1) != 102 || enc.OpaqueClock() != 102 {
		t.Fatalf("clock: %v", ts)
	}
	// Resetting the opaque clock restores numeric RV encoding (used on resync retry).
	enc.SetOpaqueClock(0)
	rec2, err := enc.Encode("a", time.UnixMicro(200), []batch.Event{{UID: "x", ResourceVersion: "42", Op: batch.OpAdded}})
	if err != nil {
		t.Fatal(err)
	}
	defer rec2.Release()
	rv := rec2.Column(rec2.Schema().FieldIndices(kschema.ColRV)[0]).(*array.Int64)
	if rv.Value(0) != 42 || enc.OpaqueClock() != 0 {
		t.Fatalf("expected numeric rv=42 and opaqueClock=0 after reset, got rv=%d clock=%d", rv.Value(0), enc.OpaqueClock())
	}
}
