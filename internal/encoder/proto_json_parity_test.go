package encoder

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/bored-engineer/icekube/internal/batch"
	kschema "github.com/bored-engineer/icekube/internal/schema"
)

// encodeBoth encodes obj from its protobuf and JSON representations and returns
// the resulting rows, so differences between the two decoders show up.
func encodeBoth(t *testing.T, gvk schema.GroupVersionKind, fields []iceberg.NestedField, obj interface{ Marshal() ([]byte, error) }) (fromProto, fromJSON map[string]any) {
	t.Helper()
	envelope := []iceberg.NestedField{
		{ID: kschema.FieldIDCluster, Name: kschema.ColCluster, Type: iceberg.PrimitiveTypes.String, Required: true},
		{ID: kschema.FieldIDUID, Name: kschema.ColUID, Type: iceberg.PrimitiveTypes.String, Required: true},
		{ID: kschema.FieldIDRV, Name: kschema.ColRV, Type: iceberg.PrimitiveTypes.Int64, Required: true},
		{ID: kschema.FieldIDOp, Name: kschema.ColOp, Type: iceberg.PrimitiveTypes.String, Required: true},
		{ID: kschema.FieldIDSynthetic, Name: kschema.ColSynthetic, Type: iceberg.PrimitiveTypes.Bool, Required: true},
		{ID: kschema.FieldIDTS, Name: kschema.ColTS, Type: iceberg.PrimitiveTypes.TimestampTz, Required: true},
	}
	enc, err := NewBatchEncoder(iceberg.NewSchema(0, append(envelope, fields...)...), DescriptorForGVK(gvk))
	if err != nil {
		t.Fatalf("NewBatchEncoder: %v", err)
	}
	enc.SetGVK(gvk)
	protoRaw, err := obj.Marshal()
	if err != nil {
		t.Fatalf("marshal proto: %v", err)
	}
	jsonRaw, err := json.Marshal(obj)
	if err != nil {
		t.Fatalf("marshal json: %v", err)
	}
	encode := func(contentType string, raw []byte) map[string]any {
		rec, err := enc.Encode("c", time.Now(), []batch.Event{{UID: "u", ResourceVersion: "1", Op: batch.OpAdded, ContentType: contentType, Raw: raw}})
		if err != nil {
			t.Fatalf("Encode %s: %v", contentType, err)
		}
		defer rec.Release()
		out, err := rec.MarshalJSON()
		if err != nil {
			t.Fatalf("MarshalJSON: %v", err)
		}
		var rows []map[string]any
		if err := json.Unmarshal(out, &rows); err != nil {
			t.Fatalf("unmarshal rows: %v", err)
		}
		return rows[0]
	}
	return encode(batch.ContentTypeProtobuf, protoRaw), encode(batch.ContentTypeJSON, jsonRaw)
}

func structField(id int, name string, fields ...iceberg.NestedField) iceberg.NestedField {
	return iceberg.NestedField{ID: id, Name: name, Type: &iceberg.StructType{FieldList: fields}}
}

func stringField(id int, name string) iceberg.NestedField {
	return iceberg.NestedField{ID: id, Name: name, Type: iceberg.PrimitiveTypes.String}
}

func TestProtoTypeMetaTimesAndFieldsV1(t *testing.T) {
	const managed = `{"f:spec":{"f:nodeName":{}}}`
	pod := &corev1.Pod{ // No TypeMeta, like items of a typed list.
		ObjectMeta: metav1.ObjectMeta{
			Name:          "a",
			ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "kubectl", FieldsV1: metav1.NewFieldsV1(managed)}},
		},
	}
	fields := []iceberg.NestedField{
		stringField(10, "apiVersion"),
		stringField(11, "kind"),
		structField(12, "metadata",
			iceberg.NestedField{ID: 13, Name: "creationTimestamp", Type: iceberg.PrimitiveTypes.TimestampTz},
			iceberg.NestedField{ID: 14, Name: "managedFields", Type: &iceberg.ListType{
				ElementID: 15, Element: &iceberg.StructType{FieldList: []iceberg.NestedField{stringField(16, "manager"), stringField(17, "fieldsV1")}},
			}},
		),
	}
	fromProto, fromJSON := encodeBoth(t, schema.GroupVersionKind{Version: "v1", Kind: "Pod"}, fields, pod)
	for name, row := range map[string]map[string]any{"proto": fromProto, "json": fromJSON} {
		if row["apiVersion"] != "v1" || row["kind"] != "Pod" {
			t.Errorf("%s: apiVersion=%v kind=%v", name, row["apiVersion"], row["kind"])
		}
		meta := row["metadata"].(map[string]any)
		if meta["creationTimestamp"] != nil {
			t.Errorf("%s: unset creationTimestamp = %v, want null", name, meta["creationTimestamp"])
		}
		entry := meta["managedFields"].([]any)[0].(map[string]any)
		if entry["fieldsV1"] != managed {
			t.Errorf("%s: fieldsV1 = %v, want %s", name, entry["fieldsV1"], managed)
		}
	}
}

// Subtrees beyond the nesting limit are stored as JSON strings, and must hold the
// same JSON whichever wire format they came from.
func TestProtoTruncatedSubtreesMatchJSON(t *testing.T) {
	started := metav1.NewTime(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
	port := intstr.FromInt32(8080)
	pod := &corev1.Pod{
		Spec: corev1.PodSpec{
			Affinity: &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{
					MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "kubernetes.io/arch", Operator: corev1.NodeSelectorOpIn, Values: []string{"amd64"}}},
				}}},
			}},
			SecurityContext: &corev1.PodSecurityContext{RunAsNonRoot: new(true)},
		},
		Status: corev1.PodStatus{StartTime: &started},
	}
	fromProto, fromJSON := encodeBoth(t, schema.GroupVersionKind{Version: "v1", Kind: "Pod"}, []iceberg.NestedField{
		structField(10, "spec", stringField(11, "affinity"), stringField(12, "securityContext")),
		structField(13, "status", iceberg.NestedField{ID: 14, Name: "startTime", Type: iceberg.PrimitiveTypes.TimestampTz}),
	}, pod)
	assertSameJSON(t, "spec.affinity", fromProto["spec"].(map[string]any)["affinity"], fromJSON["spec"].(map[string]any)["affinity"])
	assertSameJSON(t, "spec.securityContext", fromProto["spec"].(map[string]any)["securityContext"], fromJSON["spec"].(map[string]any)["securityContext"])

	// Whole status/strategy subtrees as strings exercise timestamps and IntOrString.
	fromProto, fromJSON = encodeBoth(t, schema.GroupVersionKind{Version: "v1", Kind: "Pod"}, []iceberg.NestedField{stringField(10, "status")}, pod)
	pStatus := map[string]any{}
	jStatus := map[string]any{}
	if err := json.Unmarshal([]byte(fromProto["status"].(string)), &pStatus); err != nil {
		t.Fatalf("proto status is not JSON: %v", err)
	}
	if err := json.Unmarshal([]byte(fromJSON["status"].(string)), &jStatus); err != nil {
		t.Fatalf("json status is not JSON: %v", err)
	}
	if pStatus["startTime"] != jStatus["startTime"] {
		t.Errorf("startTime: proto=%v json=%v", pStatus["startTime"], jStatus["startTime"])
	}

	dep := &appsv1.Deployment{Spec: appsv1.DeploymentSpec{Strategy: appsv1.DeploymentStrategy{
		Type: appsv1.RollingUpdateDeploymentStrategyType, RollingUpdate: &appsv1.RollingUpdateDeployment{MaxSurge: &port},
	}}}
	fromProto, fromJSON = encodeBoth(t, schema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "Deployment"},
		[]iceberg.NestedField{structField(10, "spec", stringField(11, "strategy"))}, dep)
	assertSameJSON(t, "spec.strategy", fromProto["spec"].(map[string]any)["strategy"], fromJSON["spec"].(map[string]any)["strategy"])
}

func assertSameJSON(t *testing.T, name string, a, b any) {
	t.Helper()
	var va, vb any
	if err := json.Unmarshal([]byte(a.(string)), &va); err != nil {
		t.Fatalf("%s from proto is not JSON: %v (%v)", name, err, a)
	}
	if err := json.Unmarshal([]byte(b.(string)), &vb); err != nil {
		t.Fatalf("%s from json is not JSON: %v (%v)", name, err, b)
	}
	if !reflect.DeepEqual(va, vb) {
		t.Errorf("%s differs:\nproto: %v\njson:  %v", name, a, b)
	}
}

// Protobuf always sends non-pointer scalars, even when unset. Rows must not depend
// on the wire format, which differs between clusters after a fallback to JSON.
func TestProtoOmitsUnsetFieldsLikeJSON(t *testing.T) {
	zero := int64(0)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "a"},
		Spec: corev1.PodSpec{
			TerminationGracePeriodSeconds: &zero, // explicitly zero, so it must be kept
			Containers: []corev1.Container{{
				Name:  "c",
				Env:   []corev1.EnvVar{{Name: "EMPTY"}},
				Ports: []corev1.ContainerPort{{ContainerPort: 80}},
			}},
		},
		Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: "c"}}},
	}
	fromProto, fromJSON := encodeBoth(t, schema.GroupVersionKind{Version: "v1", Kind: "Pod"}, []iceberg.NestedField{
		structField(10, "metadata", stringField(11, "namespace"), iceberg.NestedField{ID: 12, Name: "generation", Type: iceberg.PrimitiveTypes.Int64}),
		structField(13, "spec",
			stringField(14, "nodeName"),
			iceberg.NestedField{ID: 15, Name: "hostNetwork", Type: iceberg.PrimitiveTypes.Bool},
			iceberg.NestedField{ID: 16, Name: "terminationGracePeriodSeconds", Type: iceberg.PrimitiveTypes.Int64},
			stringField(17, "containers"),
		),
		structField(18, "status", stringField(19, "phase"), stringField(20, "containerStatuses")),
	}, pod)
	for _, parent := range []string{"metadata", "spec", "status"} {
		p, j := fromProto[parent].(map[string]any), fromJSON[parent].(map[string]any)
		for name := range j {
			if name == "containers" || name == "containerStatuses" {
				assertSameJSON(t, parent+"."+name, p[name], j[name])
			} else if !reflect.DeepEqual(p[name], j[name]) {
				t.Errorf("%s.%s: proto=%#v json=%#v", parent, name, p[name], j[name])
			}
		}
	}
	spec := fromProto["spec"].(map[string]any)
	if spec["nodeName"] != nil || spec["terminationGracePeriodSeconds"] != float64(0) {
		t.Errorf("nodeName=%#v terminationGracePeriodSeconds=%#v, want nil and 0", spec["nodeName"], spec["terminationGracePeriodSeconds"])
	}
}
