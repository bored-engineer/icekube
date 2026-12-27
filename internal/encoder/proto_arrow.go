package encoder

import (
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"google.golang.org/protobuf/encoding/protowire"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	batchv1 "k8s.io/api/batch/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	eventsv1 "k8s.io/api/events/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// ProtoMagicPrefix is the 4-byte Kubernetes protobuf wire framing prefix ("k8s\x00").
var ProtoMagicPrefix = []byte{0x6b, 0x38, 0x73, 0x00}

var (
	protoContentTypeBytes = []byte("application/vnd.kubernetes.protobuf")
	jsonContentTypeBytes  = []byte("application/json")
)

// UnwrapKubernetesProtoEnvelope strips the 4-byte "k8s\x00" magic prefix and
// unwraps the runtime.Unknown envelope, returning the inner protobuf message bytes,
// which are a part of wire, and content type.
func UnwrapKubernetesProtoEnvelope(wire []byte) (inner []byte, contentType string, err error) {
	if len(wire) < 4 || wire[0] != 0x6b || wire[1] != 0x38 || wire[2] != 0x73 || wire[3] != 0x00 {
		return wire, "", nil
	}
	fields, err := BytesFields(wire[4:])
	if err != nil {
		return nil, "", fmt.Errorf("unmarshal runtime.Unknown envelope: %w", err)
	}
	ct := fields[4]
	switch {
	case len(ct) == 0:
		return fields[2], "", nil
	case len(ct) == len(protoContentTypeBytes) && string(ct) == "application/vnd.kubernetes.protobuf":
		return fields[2], "application/vnd.kubernetes.protobuf", nil
	case len(ct) == len(jsonContentTypeBytes) && string(ct) == "application/json":
		return fields[2], "application/json", nil
	default:
		return fields[2], string(ct), nil
	}
}

// BytesFields returns the length-delimited fields 1 to 4 of a protobuf message without copying
// them. It is meant for the messages around objects, whose Unmarshal methods copy all content.
func BytesFields(raw []byte) (fields [5][]byte, err error) {
	for b := raw; len(b) > 0; {
		num, wtype, n := protowire.ConsumeTag(b)
		if n < 0 {
			return fields, protowire.ParseError(n)
		}
		size := protowire.ConsumeFieldValue(num, wtype, b[n:])
		if size < 0 {
			return fields, protowire.ParseError(size)
		}
		if int(num) < len(fields) {
			if fields[num], err = bytesValue(b[n:n+size], wtype); err != nil {
				return fields, err
			}
		}
		b = b[n+size:]
	}
	return fields, nil
}

// ExtractObjectMetaFromProto performs a lightweight protowire scan of field 1
// (metav1.ObjectMeta) on a raw Kubernetes resource protobuf message, extracting
// only uid (field 5) and resourceVersion (field 6) without decoding spec/status.
func ExtractObjectMetaFromProto(raw []byte) (uid, rv string, err error) {
	b := raw
	for len(b) > 0 {
		num, wtype, n := protowire.ConsumeTag(b)
		if n < 0 {
			return "", "", protowire.ParseError(n)
		}
		b = b[n:]

		if num == 1 && wtype == protowire.BytesType {
			metaBytes, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return "", "", protowire.ParseError(m)
			}
			return scanObjectMetaBytes(metaBytes)
		}

		m := protowire.ConsumeFieldValue(num, wtype, b)
		if m < 0 {
			return "", "", protowire.ParseError(m)
		}
		b = b[m:]
	}
	return "", "", nil
}

func scanObjectMetaBytes(metaBytes []byte) (uid, rv string, err error) {
	b := metaBytes
	for len(b) > 0 {
		num, wtype, n := protowire.ConsumeTag(b)
		if n < 0 {
			return "", "", protowire.ParseError(n)
		}
		b = b[n:]

		switch {
		case num == 5 && wtype == protowire.BytesType:
			s, m := protowire.ConsumeString(b)
			if m < 0 {
				return "", "", protowire.ParseError(m)
			}
			uid = s
			b = b[m:]
		case num == 6 && wtype == protowire.BytesType:
			s, m := protowire.ConsumeString(b)
			if m < 0 {
				return "", "", protowire.ParseError(m)
			}
			rv = s
			b = b[m:]
		default:
			m := protowire.ConsumeFieldValue(num, wtype, b)
			if m < 0 {
				return "", "", protowire.ParseError(m)
			}
			b = b[m:]
		}
		if uid != "" && rv != "" {
			return uid, rv, nil
		}
	}
	return uid, rv, nil
}

// ProtoDescriptor is a startup-cached mapping from protobuf field numbers to
// JSON/Iceberg field names and nested descriptors, built from k8s.io/api Go structs.
type ProtoDescriptor struct {
	Fields map[protowire.Number]*ProtoField
	// TypeMeta holds the apiVersion and kind of complete objects. Protobuf never
	// carries them, but JSON has them even on embedded objects, such as the
	// volumeClaimTemplates of a StatefulSet.
	TypeMeta map[string]string
}

// ProtoFieldKind classifies how a protobuf field maps to an Arrow builder.
type ProtoFieldKind int

const (
	KindScalar ProtoFieldKind = iota
	KindStruct
	KindSlice
	KindMap
	KindTime
	KindIntOrString
	KindQuantity
	KindRawExtension // RawExtension / FieldsV1: a message whose field 1 holds raw JSON
)

// ProtoField describes a single protobuf-tagged field in a K8s Go struct.
type ProtoField struct {
	Num        protowire.Number
	JSONName   string
	Inline     bool // true when json:",inline" flattens a nested protobuf submessage into its parent
	Kind       ProtoFieldKind
	Sub        *ProtoDescriptor // non-nil for KindStruct, KindSlice of structs, KindMap of structs
	ElemKind   ProtoFieldKind   // element kind for KindSlice / KindMap values
	ScalarKind reflect.Kind     // Go reflect.Kind of the scalar (or scalar slice element / map value)
	OmitZero   bool             // true when JSON omits the zero value, which protobuf still sends
}

var (
	timeType         = reflect.TypeOf(metav1.Time{})
	microTimeType    = reflect.TypeOf(metav1.MicroTime{})
	intOrStringType  = reflect.TypeOf(intstr.IntOrString{})
	quantityType     = reflect.TypeOf(resource.Quantity{})
	rawExtensionType = reflect.TypeOf(runtime.RawExtension{})
	fieldsV1Type     = reflect.TypeOf(metav1.FieldsV1{})

	descCacheMu sync.RWMutex
	descCache   = make(map[reflect.Type]*ProtoDescriptor)
)

// DefaultProtoRegistry maps core Kubernetes GVKs to their compiled Go struct types
// for direct protowire -> Arrow decoding.
var DefaultProtoRegistry = map[schema.GroupVersionKind]reflect.Type{
	{Group: "", Version: "v1", Kind: "Pod"}:                                                 reflect.TypeOf(corev1.Pod{}),
	{Group: "", Version: "v1", Kind: "Node"}:                                                reflect.TypeOf(corev1.Node{}),
	{Group: "", Version: "v1", Kind: "Namespace"}:                                           reflect.TypeOf(corev1.Namespace{}),
	{Group: "", Version: "v1", Kind: "Service"}:                                             reflect.TypeOf(corev1.Service{}),
	{Group: "", Version: "v1", Kind: "ConfigMap"}:                                           reflect.TypeOf(corev1.ConfigMap{}),
	{Group: "", Version: "v1", Kind: "Secret"}:                                              reflect.TypeOf(corev1.Secret{}),
	{Group: "", Version: "v1", Kind: "ServiceAccount"}:                                      reflect.TypeOf(corev1.ServiceAccount{}),
	{Group: "", Version: "v1", Kind: "Event"}:                                               reflect.TypeOf(corev1.Event{}),
	{Group: "", Version: "v1", Kind: "Endpoints"}:                                           reflect.TypeOf(corev1.Endpoints{}),
	{Group: "", Version: "v1", Kind: "LimitRange"}:                                          reflect.TypeOf(corev1.LimitRange{}),
	{Group: "", Version: "v1", Kind: "ResourceQuota"}:                                       reflect.TypeOf(corev1.ResourceQuota{}),
	{Group: "", Version: "v1", Kind: "ReplicationController"}:                               reflect.TypeOf(corev1.ReplicationController{}),
	{Group: "", Version: "v1", Kind: "PersistentVolume"}:                                    reflect.TypeOf(corev1.PersistentVolume{}),
	{Group: "", Version: "v1", Kind: "PersistentVolumeClaim"}:                               reflect.TypeOf(corev1.PersistentVolumeClaim{}),
	{Group: "apps", Version: "v1", Kind: "Deployment"}:                                      reflect.TypeOf(appsv1.Deployment{}),
	{Group: "apps", Version: "v1", Kind: "DaemonSet"}:                                       reflect.TypeOf(appsv1.DaemonSet{}),
	{Group: "apps", Version: "v1", Kind: "StatefulSet"}:                                     reflect.TypeOf(appsv1.StatefulSet{}),
	{Group: "apps", Version: "v1", Kind: "ReplicaSet"}:                                      reflect.TypeOf(appsv1.ReplicaSet{}),
	{Group: "batch", Version: "v1", Kind: "Job"}:                                            reflect.TypeOf(batchv1.Job{}),
	{Group: "batch", Version: "v1", Kind: "CronJob"}:                                        reflect.TypeOf(batchv1.CronJob{}),
	{Group: "networking.k8s.io", Version: "v1", Kind: "Ingress"}:                            reflect.TypeOf(networkingv1.Ingress{}),
	{Group: "networking.k8s.io", Version: "v1", Kind: "NetworkPolicy"}:                      reflect.TypeOf(networkingv1.NetworkPolicy{}),
	{Group: "networking.k8s.io", Version: "v1", Kind: "IngressClass"}:                       reflect.TypeOf(networkingv1.IngressClass{}),
	{Group: "discovery.k8s.io", Version: "v1", Kind: "EndpointSlice"}:                       reflect.TypeOf(discoveryv1.EndpointSlice{}),
	{Group: "rbac.authorization.k8s.io", Version: "v1", Kind: "Role"}:                       reflect.TypeOf(rbacv1.Role{}),
	{Group: "rbac.authorization.k8s.io", Version: "v1", Kind: "RoleBinding"}:                reflect.TypeOf(rbacv1.RoleBinding{}),
	{Group: "rbac.authorization.k8s.io", Version: "v1", Kind: "ClusterRole"}:                reflect.TypeOf(rbacv1.ClusterRole{}),
	{Group: "rbac.authorization.k8s.io", Version: "v1", Kind: "ClusterRoleBinding"}:         reflect.TypeOf(rbacv1.ClusterRoleBinding{}),
	{Group: "storage.k8s.io", Version: "v1", Kind: "StorageClass"}:                          reflect.TypeOf(storagev1.StorageClass{}),
	{Group: "storage.k8s.io", Version: "v1", Kind: "CSIDriver"}:                             reflect.TypeOf(storagev1.CSIDriver{}),
	{Group: "storage.k8s.io", Version: "v1", Kind: "CSINode"}:                               reflect.TypeOf(storagev1.CSINode{}),
	{Group: "storage.k8s.io", Version: "v1", Kind: "VolumeAttachment"}:                      reflect.TypeOf(storagev1.VolumeAttachment{}),
	{Group: "policy", Version: "v1", Kind: "PodDisruptionBudget"}:                           reflect.TypeOf(policyv1.PodDisruptionBudget{}),
	{Group: "autoscaling", Version: "v2", Kind: "HorizontalPodAutoscaler"}:                  reflect.TypeOf(autoscalingv2.HorizontalPodAutoscaler{}),
	{Group: "scheduling.k8s.io", Version: "v1", Kind: "PriorityClass"}:                      reflect.TypeOf(schedulingv1.PriorityClass{}),
	{Group: "coordination.k8s.io", Version: "v1", Kind: "Lease"}:                            reflect.TypeOf(coordinationv1.Lease{}),
	{Group: "events.k8s.io", Version: "v1", Kind: "Event"}:                                  reflect.TypeOf(eventsv1.Event{}),
	{Group: "admissionregistration.k8s.io", Version: "v1", Kind: "MutatingWebhookConfiguration"}:   reflect.TypeOf(admissionregistrationv1.MutatingWebhookConfiguration{}),
	{Group: "admissionregistration.k8s.io", Version: "v1", Kind: "ValidatingWebhookConfiguration"}: reflect.TypeOf(admissionregistrationv1.ValidatingWebhookConfiguration{}),
}

// DescriptorForGVK returns a cached ProtoDescriptor for a built-in K8s GVK, or
// nil if the GVK is not registered (e.g., CRDs, which use the JSON path).
func DescriptorForGVK(gvk schema.GroupVersionKind) *ProtoDescriptor {
	t, ok := DefaultProtoRegistry[gvk]
	if !ok {
		return nil
	}
	return BuildProtoDescriptor(t)
}

// BuildProtoDescriptor builds (and caches) a ProtoDescriptor from a Go struct type
// annotated with Kubernetes protobuf and json struct tags.
func BuildProtoDescriptor(t reflect.Type) *ProtoDescriptor {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t.Kind() != reflect.Struct {
		return nil
	}

	descCacheMu.RLock()
	if d, ok := descCache[t]; ok {
		descCacheMu.RUnlock()
		return d
	}
	descCacheMu.RUnlock()

	descCacheMu.Lock()
	defer descCacheMu.Unlock()
	return buildProtoDescriptorLocked(t)
}

func buildProtoDescriptorLocked(t reflect.Type) *ProtoDescriptor {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t.Kind() != reflect.Struct {
		return nil
	}
	if d, ok := descCache[t]; ok {
		return d
	}

	d := &ProtoDescriptor{Fields: make(map[protowire.Number]*ProtoField)}
	// Pre-register while holding descCacheMu to break recursive struct cycles safely.
	descCache[t] = d
	for gvk, typ := range DefaultProtoRegistry {
		if typ == t {
			apiVersion, kind := gvk.ToAPIVersionAndKind()
			d.TypeMeta = map[string]string{"apiVersion": apiVersion, "kind": kind}
		}
	}

	for i := 0; i < t.NumField(); i++ {
		sf := t.Field(i)
		if !sf.IsExported() {
			continue
		}
		pbTag := sf.Tag.Get("protobuf")
		if pbTag == "" || pbTag == "-" {
			continue
		}
		num, ok := parseProtoFieldNum(pbTag)
		if !ok {
			continue
		}
		jsonTag := sf.Tag.Get("json")
		jsonName := parseJSONFieldName(jsonTag, sf.Name)
		if jsonName == "-" {
			continue
		}

		pf := &ProtoField{
			Num:      num,
			JSONName: jsonName,
			Inline:   isInlineStructField(sf, jsonTag),
		}
		ft := sf.Type
		for ft.Kind() == reflect.Pointer {
			ft = ft.Elem()
		}

		switch {
		case ft == timeType || ft == microTimeType:
			pf.Kind = KindTime
			pf.OmitZero = sf.Type.Kind() != reflect.Pointer && hasJSONOption(jsonTag, "omitzero")
		case ft == intOrStringType:
			pf.Kind = KindIntOrString
		case ft == quantityType:
			pf.Kind = KindQuantity
		case ft == rawExtensionType || ft == fieldsV1Type:
			pf.Kind = KindRawExtension
		case ft.Kind() == reflect.Map:
			pf.Kind = KindMap
			vt := ft.Elem()
			for vt.Kind() == reflect.Pointer {
				vt = vt.Elem()
			}
			pf.ElemKind, pf.Sub = classifyElemTypeLocked(vt)
			pf.ScalarKind = vt.Kind()
		case ft.Kind() == reflect.Slice && ft.Elem().Kind() != reflect.Uint8:
			pf.Kind = KindSlice
			et := ft.Elem()
			for et.Kind() == reflect.Pointer {
				et = et.Elem()
			}
			pf.ElemKind, pf.Sub = classifyElemTypeLocked(et)
			pf.ScalarKind = et.Kind()
		case ft.Kind() == reflect.Struct:
			pf.Kind = KindStruct
			pf.Sub = buildProtoDescriptorLocked(ft)
		default:
			pf.Kind = KindScalar
			pf.ScalarKind = ft.Kind()
			// Pointers are only sent when set, so their zero values are meaningful.
			pf.OmitZero = sf.Type.Kind() != reflect.Pointer && (hasJSONOption(jsonTag, "omitempty") || hasJSONOption(jsonTag, "omitzero"))
		}

		d.Fields[num] = pf
	}

	return d
}

func classifyElemTypeLocked(t reflect.Type) (ProtoFieldKind, *ProtoDescriptor) {
	switch {
	case t == timeType || t == microTimeType:
		return KindTime, nil
	case t == intOrStringType:
		return KindIntOrString, nil
	case t == quantityType:
		return KindQuantity, nil
	case t == rawExtensionType || t == fieldsV1Type:
		return KindRawExtension, nil
	case t.Kind() == reflect.Struct:
		return KindStruct, buildProtoDescriptorLocked(t)
	default:
		return KindScalar, nil
	}
}

func parseProtoFieldNum(tag string) (protowire.Number, bool) {
	parts := strings.Split(tag, ",")
	if len(parts) < 2 {
		return 0, false
	}
	n, err := strconv.Atoi(parts[1])
	if err != nil || n <= 0 {
		return 0, false
	}
	return protowire.Number(n), true
}

func parseJSONFieldName(tag, fallback string) string {
	if tag == "" {
		return fallback
	}
	name, _, _ := strings.Cut(tag, ",")
	if name == "" {
		return fallback
	}
	return name
}

func hasJSONOption(tag, option string) bool {
	return slices.Contains(strings.Split(tag, ",")[1:], option)
}

func isInlineStructField(sf reflect.StructField, jsonTag string) bool {
	if hasJSONOption(jsonTag, "inline") {
		return true
	}
	// Go's encoding/json flattens any anonymous embedded struct with an empty
	// json name (e.g., `VolumeSource` with `json:""` or `json:",omitempty"`).
	name, _, _ := strings.Cut(jsonTag, ",")
	return sf.Anonymous && name == ""
}

// parseProtoMessage walks a protobuf wire message using desc and collects field
// values keyed by JSONName. Repeated fields accumulate into []any; maps into map[string]any.
// With strict, unknown fields are an error, see ErrNeedsJSON. It is only used for what
// messagePlan does not cover, as it needs many allocations.
func parseProtoMessage(raw []byte, desc *ProtoDescriptor, strict bool) (map[string]any, error) {
	out := make(map[string]any)
	for k, v := range desc.TypeMeta {
		out[k] = v
	}
	b := raw
	for len(b) > 0 {
		num, wtype, n := protowire.ConsumeTag(b)
		if n < 0 {
			return nil, protowire.ParseError(n)
		}
		b = b[n:]

		pf, known := desc.Fields[num]
		if !known {
			if strict {
				return nil, fmt.Errorf("%w: unknown field %d", ErrNeedsJSON, num)
			}
			m := protowire.ConsumeFieldValue(num, wtype, b)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			b = b[m:]
			continue
		}

		switch pf.Kind {
		case KindMap:
			if wtype != protowire.BytesType {
				m := protowire.ConsumeFieldValue(num, wtype, b)
				if m < 0 {
					return nil, protowire.ParseError(m)
				}
				b = b[m:]
				continue
			}
			entryBytes, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			b = b[m:]
			k, v, err := parseProtoMapEntry(entryBytes, pf.ElemKind, pf.ScalarKind, pf.Sub, strict)
			if err != nil {
				return nil, err
			}
			mp, ok := out[pf.JSONName].(map[string]any)
			if !ok {
				mp = make(map[string]any)
				out[pf.JSONName] = mp
			}
			mp[k] = v

		case KindSlice:
			if pf.ElemKind == KindScalar && wtype == protowire.BytesType && isPackableScalarKind(pf.ScalarKind) {
				packed, m := protowire.ConsumeBytes(b)
				if m < 0 {
					return nil, protowire.ParseError(m)
				}
				b = b[m:]
				vals, err := unpackScalarSlice(packed, pf.ScalarKind)
				if err != nil {
					return nil, err
				}
				sl, _ := out[pf.JSONName].([]any)
				out[pf.JSONName] = append(sl, vals...)
				continue
			}
			val, consumed, err := consumeProtoSingleValue(b, wtype, pf.ElemKind, pf.ScalarKind, pf.Sub, strict)
			if err != nil {
				return nil, err
			}
			b = b[consumed:]
			sl, _ := out[pf.JSONName].([]any)
			out[pf.JSONName] = append(sl, val)

		default:
			val, consumed, err := consumeProtoSingleValue(b, wtype, pf.Kind, pf.ScalarKind, pf.Sub, strict)
			if err != nil {
				return nil, err
			}
			b = b[consumed:]
			if pf.OmitZero && isZeroScalar(val) {
				// Unset, and NULL or absent in rows decoded from JSON.
				continue
			}
			if pf.Inline {
				if m, ok := val.(map[string]any); ok {
					for k, v := range m {
						out[k] = v
					}
					continue
				}
			}
			out[pf.JSONName] = val
		}
	}
	return out, nil
}

func isZeroScalar(v any) bool {
	switch val := v.(type) {
	case nil: // a zero time
		return true
	case string:
		return val == ""
	case int64:
		return val == 0
	case bool:
		return !val
	case float64:
		return val == 0
	case []byte:
		return len(val) == 0
	default:
		return false
	}
}

func parseProtoMapEntry(entry []byte, valKind ProtoFieldKind, valScalar reflect.Kind, valSub *ProtoDescriptor, strict bool) (string, any, error) {
	var key string
	var val any
	b := entry
	for len(b) > 0 {
		num, wtype, n := protowire.ConsumeTag(b)
		if n < 0 {
			return "", nil, protowire.ParseError(n)
		}
		b = b[n:]
		switch num {
		case 1:
			if wtype == protowire.BytesType {
				s, m := protowire.ConsumeString(b)
				if m < 0 {
					return "", nil, protowire.ParseError(m)
				}
				key = s
				b = b[m:]
				continue
			}
		case 2:
			v, m, err := consumeProtoSingleValue(b, wtype, valKind, valScalar, valSub, strict)
			if err != nil {
				return "", nil, err
			}
			val = v
			b = b[m:]
			continue
		}
		m := protowire.ConsumeFieldValue(num, wtype, b)
		if m < 0 {
			return "", nil, protowire.ParseError(m)
		}
		b = b[m:]
	}
	return key, val, nil
}

func consumeProtoSingleValue(b []byte, wtype protowire.Type, kind ProtoFieldKind, scalar reflect.Kind, sub *ProtoDescriptor, strict bool) (any, int, error) {
	switch wtype {
	case protowire.VarintType:
		v, m := protowire.ConsumeVarint(b)
		if m < 0 {
			return nil, 0, protowire.ParseError(m)
		}
		if scalar == reflect.Bool {
			return v != 0, m, nil
		}
		return int64(v), m, nil

	case protowire.Fixed32Type:
		v, m := protowire.ConsumeFixed32(b)
		if m < 0 {
			return nil, 0, protowire.ParseError(m)
		}
		return float64(math.Float32frombits(v)), m, nil

	case protowire.Fixed64Type:
		v, m := protowire.ConsumeFixed64(b)
		if m < 0 {
			return nil, 0, protowire.ParseError(m)
		}
		return math.Float64frombits(v), m, nil

	case protowire.BytesType:
		raw, m := protowire.ConsumeBytes(b)
		if m < 0 {
			return nil, 0, protowire.ParseError(m)
		}
		switch kind {
		case KindTime:
			if len(raw) == 0 {
				// Kubernetes encodes a zero metav1.Time as an empty message (JSON null).
				return nil, m, nil
			}
			ts, err := decodeProtoTime(raw)
			return ts, m, err
		case KindIntOrString:
			v, err := decodeProtoIntOrString(raw)
			return v, m, err
		case KindQuantity:
			s, err := decodeProtoQuantity(raw)
			return s, m, err
		case KindRawExtension:
			s, err := decodeProtoRawJSON(raw)
			return s, m, err
		case KindStruct:
			if sub == nil {
				return string(raw), m, nil
			}
			nested, err := parseProtoMessage(raw, sub, strict)
			return nested, m, err
		default:
			if scalar == reflect.String {
				return string(raw), m, nil
			}
			return raw, m, nil
		}

	default:
		m := protowire.ConsumeFieldValue(0, wtype, b)
		if m < 0 {
			return nil, 0, protowire.ParseError(m)
		}
		return nil, m, nil
	}
}

func decodeProtoTime(raw []byte) (arrow.Timestamp, error) {
	var sec, nanos int64
	b := raw
	for len(b) > 0 {
		num, wtype, n := protowire.ConsumeTag(b)
		if n < 0 {
			return 0, protowire.ParseError(n)
		}
		b = b[n:]
		if wtype == protowire.VarintType {
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return 0, protowire.ParseError(m)
			}
			b = b[m:]
			if num == 1 {
				sec = int64(v)
			} else if num == 2 {
				nanos = int64(v)
			}
			continue
		}
		m := protowire.ConsumeFieldValue(num, wtype, b)
		if m < 0 {
			return 0, protowire.ParseError(m)
		}
		b = b[m:]
	}
	return arrow.Timestamp(sec*1_000_000 + nanos/1_000), nil
}

// decodeProtoIntOrString returns an int64 or string, matching the JSON encoding.
func decodeProtoIntOrString(raw []byte) (any, error) {
	typ, number, text, err := parseProtoIntOrString(raw)
	if err != nil {
		return "", err
	}
	if typ == int64(intstr.String) {
		return string(text), nil
	}
	return number, nil
}

func parseProtoIntOrString(raw []byte) (typ, intVal int64, strVal []byte, err error) {
	b := raw
	for len(b) > 0 {
		num, wtype, n := protowire.ConsumeTag(b)
		if n < 0 {
			return 0, 0, nil, protowire.ParseError(n)
		}
		b = b[n:]
		switch {
		case num == 1 && wtype == protowire.VarintType:
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return 0, 0, nil, protowire.ParseError(m)
			}
			typ = int64(v)
			b = b[m:]
		case num == 2 && wtype == protowire.VarintType:
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return 0, 0, nil, protowire.ParseError(m)
			}
			intVal = int64(v)
			b = b[m:]
		case num == 3 && wtype == protowire.BytesType:
			s, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return 0, 0, nil, protowire.ParseError(m)
			}
			strVal = s
			b = b[m:]
		default:
			m := protowire.ConsumeFieldValue(num, wtype, b)
			if m < 0 {
				return 0, 0, nil, protowire.ParseError(m)
			}
			b = b[m:]
		}
	}
	return typ, intVal, strVal, nil
}

// decodeProtoRawJSON extracts the raw JSON payload (field 1) of a RawExtension
// or FieldsV1 message.
func decodeProtoRawJSON(raw []byte) (any, error) {
	s, err := decodeProtoQuantity(raw)
	if err != nil || s == "" {
		return nil, err
	}
	return json.RawMessage(s), nil
}

// decodeProtoQuantity returns string field 1 of a message.
func decodeProtoQuantity(raw []byte) (string, error) {
	b, err := firstBytesField(raw)
	return string(b), err
}

// firstBytesField returns the content of field 1 of a message.
func firstBytesField(raw []byte) ([]byte, error) {
	b := raw
	for len(b) > 0 {
		num, wtype, n := protowire.ConsumeTag(b)
		if n < 0 {
			return nil, protowire.ParseError(n)
		}
		b = b[n:]
		if num == 1 && wtype == protowire.BytesType {
			v, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			return v, nil
		}
		m := protowire.ConsumeFieldValue(num, wtype, b)
		if m < 0 {
			return nil, protowire.ParseError(m)
		}
		b = b[m:]
	}
	return nil, nil
}

func appendProtoValue(b array.Builder, dt arrow.DataType, v any) error {
	if v == nil {
		b.AppendNull()
		return nil
	}

	switch builder := b.(type) {
	case *array.StringBuilder:
		switch val := v.(type) {
		case string:
			builder.Append(val)
		case []byte:
			builder.Append(string(val))
		case int64:
			builder.Append(strconv.FormatInt(val, 10))
		case json.RawMessage:
			builder.Append(string(val))
		default:
			return appendJSONValue(b, dt, protoToJSON(v))
		}
		return nil

	case *array.BooleanBuilder:
		switch val := v.(type) {
		case int64:
			builder.Append(val != 0)
		case bool:
			builder.Append(val)
		default:
			builder.AppendNull()
		}
		return nil

	case *array.TimestampBuilder:
		switch val := v.(type) {
		case arrow.Timestamp:
			builder.Append(val)
		case string:
			return appendJSONValue(b, dt, val)
		default:
			builder.AppendNull()
		}
		return nil

	case *array.BinaryBuilder:
		switch val := v.(type) {
		case []byte:
			builder.Append(val)
		case string:
			builder.Append([]byte(val))
		default:
			builder.AppendNull()
		}
		return nil

	case *array.StructBuilder:
		m, ok := v.(map[string]any)
		if !ok {
			builder.AppendNull()
			return nil
		}
		builder.Append(true)
		st := dt.(*arrow.StructType)
		for i := 0; i < st.NumFields(); i++ {
			field := st.Field(i)
			fv, exists := m[field.Name]
			if !exists || fv == nil {
				builder.FieldBuilder(i).AppendNull()
				continue
			}
			if err := appendProtoValue(builder.FieldBuilder(i), field.Type, fv); err != nil {
				return fmt.Errorf("%s: %w", field.Name, err)
			}
		}
		return nil

	case *array.ListBuilder:
		arr, ok := v.([]any)
		if !ok {
			builder.AppendNull()
			return nil
		}
		builder.Append(true)
		vb, elemType := builder.ValueBuilder(), dt.(*arrow.ListType).Elem()
		for _, elem := range arr {
			if err := appendProtoValue(vb, elemType, elem); err != nil {
				return err
			}
		}
		return nil

	case *array.MapBuilder:
		m, ok := v.(map[string]any)
		if !ok {
			builder.AppendNull()
			return nil
		}
		builder.Append(true)
		keys := make([]string, 0, len(m))
		for k := range m {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		kb := builder.KeyBuilder().(*array.StringBuilder)
		ib, itemType := builder.ItemBuilder(), dt.(*arrow.MapType).ItemType()
		for _, k := range keys {
			kb.Append(k)
			if err := appendProtoValue(ib, itemType, m[k]); err != nil {
				return fmt.Errorf("map[%s]: %w", k, err)
			}
		}
		return nil

	default:
		return appendJSONValue(b, dt, v)
	}
}

// protoToJSON converts a decoded protobuf subtree to values that json.Marshal
// renders the way the Kubernetes JSON API would. It is used for subtrees stored
// as raw JSON strings (schema cycles and nesting beyond MaxNestingDepth).
func protoToJSON(v any) any {
	switch val := v.(type) {
	case arrow.Timestamp:
		return time.UnixMicro(int64(val)).UTC().Format(time.RFC3339Nano)
	case map[string]any:
		out := make(map[string]any, len(val))
		for k, elem := range val {
			out[k] = protoToJSON(elem)
		}
		return out
	case []any:
		out := make([]any, len(val))
		for i, elem := range val {
			out[i] = protoToJSON(elem)
		}
		return out
	default:
		return v
	}
}

func isPackableScalarKind(k reflect.Kind) bool {
	switch k {
	case reflect.Bool, reflect.Int, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint32, reflect.Uint64,
		reflect.Float32, reflect.Float64:
		return true
	default:
		return false
	}
}

func unpackScalarSlice(packed []byte, k reflect.Kind) ([]any, error) {
	var out []any
	b := packed
	for len(b) > 0 {
		switch k {
		case reflect.Float32:
			v, m := protowire.ConsumeFixed32(b)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			out = append(out, float64(math.Float32frombits(v)))
			b = b[m:]
		case reflect.Float64:
			v, m := protowire.ConsumeFixed64(b)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			out = append(out, math.Float64frombits(v))
			b = b[m:]
		case reflect.Bool:
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			out = append(out, v != 0)
			b = b[m:]
		default:
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			out = append(out, int64(v))
			b = b[m:]
		}
	}
	return out, nil
}
