package encoder

import (
	"fmt"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"google.golang.org/protobuf/encoding/protowire"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// ProtoMagicPrefix is the 4-byte Kubernetes protobuf wire framing prefix ("k8s\x00").
var ProtoMagicPrefix = []byte{0x6b, 0x38, 0x73, 0x00}

// UnwrapKubernetesProtoEnvelope strips the 4-byte "k8s\x00" magic prefix and
// unwraps the runtime.Unknown envelope, returning the inner protobuf message bytes
// and content type.
func UnwrapKubernetesProtoEnvelope(wire []byte) (inner []byte, contentType string, err error) {
	if len(wire) < 4 || string(wire[:4]) != string(ProtoMagicPrefix) {
		return wire, "", nil
	}
	var unk runtime.Unknown
	if err := unk.Unmarshal(wire[4:]); err != nil {
		return nil, "", fmt.Errorf("unmarshal runtime.Unknown envelope: %w", err)
	}
	return unk.Raw, unk.ContentType, nil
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
	KindRawExtension
)

// ProtoField describes a single protobuf-tagged field in a K8s Go struct.
type ProtoField struct {
	Num            protowire.Number
	JSONName       string
	Inline         bool             // true when json:",inline" flattens a nested protobuf submessage into its parent
	Kind           ProtoFieldKind
	Sub            *ProtoDescriptor // non-nil for KindStruct, KindSlice of structs, KindMap of structs
	ElemKind       ProtoFieldKind   // element kind for KindSlice / KindMap values
	ElemScalarKind reflect.Kind     // Go reflect.Kind for packed scalar slice unpacking (Int32/Int64/Bool/Float32/Float64)
}

var (
	timeType         = reflect.TypeOf(metav1.Time{})
	microTimeType    = reflect.TypeOf(metav1.MicroTime{})
	intOrStringType  = reflect.TypeOf(intstr.IntOrString{})
	quantityType     = reflect.TypeOf(resource.Quantity{})
	rawExtensionType = reflect.TypeOf(runtime.RawExtension{})

	descCacheMu sync.RWMutex
	descCache   = make(map[reflect.Type]*ProtoDescriptor)
)

// DefaultProtoRegistry maps core Kubernetes GVKs to their compiled Go struct types
// for direct protowire -> Arrow decoding.
var DefaultProtoRegistry = map[schema.GroupVersionKind]reflect.Type{
	{Group: "", Version: "v1", Kind: "Pod"}:                   reflect.TypeOf(corev1.Pod{}),
	{Group: "", Version: "v1", Kind: "Node"}:                  reflect.TypeOf(corev1.Node{}),
	{Group: "", Version: "v1", Kind: "Namespace"}:             reflect.TypeOf(corev1.Namespace{}),
	{Group: "", Version: "v1", Kind: "Service"}:               reflect.TypeOf(corev1.Service{}),
	{Group: "", Version: "v1", Kind: "ConfigMap"}:             reflect.TypeOf(corev1.ConfigMap{}),
	{Group: "", Version: "v1", Kind: "Secret"}:                reflect.TypeOf(corev1.Secret{}),
	{Group: "", Version: "v1", Kind: "PersistentVolume"}:      reflect.TypeOf(corev1.PersistentVolume{}),
	{Group: "", Version: "v1", Kind: "PersistentVolumeClaim"}: reflect.TypeOf(corev1.PersistentVolumeClaim{}),
	{Group: "apps", Version: "v1", Kind: "Deployment"}:        reflect.TypeOf(appsv1.Deployment{}),
	{Group: "apps", Version: "v1", Kind: "DaemonSet"}:         reflect.TypeOf(appsv1.DaemonSet{}),
	{Group: "apps", Version: "v1", Kind: "StatefulSet"}:       reflect.TypeOf(appsv1.StatefulSet{}),
	{Group: "apps", Version: "v1", Kind: "ReplicaSet"}:        reflect.TypeOf(appsv1.ReplicaSet{}),
	{Group: "batch", Version: "v1", Kind: "Job"}:              reflect.TypeOf(batchv1.Job{}),
	{Group: "batch", Version: "v1", Kind: "CronJob"}:          reflect.TypeOf(batchv1.CronJob{}),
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
		case ft == intOrStringType:
			pf.Kind = KindIntOrString
		case ft == quantityType:
			pf.Kind = KindQuantity
		case ft == rawExtensionType:
			pf.Kind = KindRawExtension
		case ft.Kind() == reflect.Map:
			pf.Kind = KindMap
			vt := ft.Elem()
			for vt.Kind() == reflect.Pointer {
				vt = vt.Elem()
			}
			pf.ElemKind, pf.Sub = classifyElemTypeLocked(vt)
		case ft.Kind() == reflect.Slice && ft.Elem().Kind() != reflect.Uint8:
			pf.Kind = KindSlice
			et := ft.Elem()
			for et.Kind() == reflect.Pointer {
				et = et.Elem()
			}
			pf.ElemKind, pf.Sub = classifyElemTypeLocked(et)
			if pf.ElemKind == KindScalar {
				pf.ElemScalarKind = et.Kind()
			}
		case ft.Kind() == reflect.Struct:
			pf.Kind = KindStruct
			pf.Sub = buildProtoDescriptorLocked(ft)
		default:
			pf.Kind = KindScalar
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
	case t == rawExtensionType:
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

func isInlineStructField(sf reflect.StructField, jsonTag string) bool {
	for _, opt := range strings.Split(jsonTag, ",")[1:] {
		if opt == "inline" {
			return true
		}
	}
	// Go's encoding/json flattens any anonymous embedded struct with an empty
	// json name (e.g., `VolumeSource` with `json:""` or `json:",omitempty"`).
	name, _, _ := strings.Cut(jsonTag, ",")
	return sf.Anonymous && name == ""
}

// decodeProtoTopLevel decodes a raw Kubernetes protobuf message directly into
// the top-level Arrow RecordBuilder columns (skipping the 6 metadata columns).
func decodeProtoTopLevel(raw []byte, desc *ProtoDescriptor, schema *arrow.Schema, rb *array.RecordBuilder) error {
	values, err := parseProtoMessage(raw, desc)
	if err != nil {
		return err
	}
	for i := 0; i < schema.NumFields(); i++ {
		name := schema.Field(i).Name
		if isMetadataCol(name) {
			continue
		}
		v, ok := values[name]
		if !ok || v == nil {
			rb.Field(i).AppendNull()
			continue
		}
		if err := appendProtoValue(rb.Field(i), v); err != nil {
			return fmt.Errorf("field %q: %w", name, err)
		}
	}
	return nil
}

// parseProtoMessage walks a protobuf wire message using desc and collects field
// values keyed by JSONName. Repeated fields accumulate into []any; maps into map[string]any.
func parseProtoMessage(raw []byte, desc *ProtoDescriptor) (map[string]any, error) {
	out := make(map[string]any)
	b := raw
	for len(b) > 0 {
		num, wtype, n := protowire.ConsumeTag(b)
		if n < 0 {
			return nil, protowire.ParseError(n)
		}
		b = b[n:]

		pf, known := desc.Fields[num]
		if !known {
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
			k, v, err := parseProtoMapEntry(entryBytes, pf.ElemKind, pf.Sub)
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
			if pf.ElemKind == KindScalar && wtype == protowire.BytesType && isPackableScalarKind(pf.ElemScalarKind) {
				packed, m := protowire.ConsumeBytes(b)
				if m < 0 {
					return nil, protowire.ParseError(m)
				}
				b = b[m:]
				vals, err := unpackScalarSlice(packed, pf.ElemScalarKind)
				if err != nil {
					return nil, err
				}
				sl, _ := out[pf.JSONName].([]any)
				out[pf.JSONName] = append(sl, vals...)
				continue
			}
			val, consumed, err := consumeProtoSingleValue(b, wtype, pf.ElemKind, pf.Sub)
			if err != nil {
				return nil, err
			}
			b = b[consumed:]
			sl, _ := out[pf.JSONName].([]any)
			out[pf.JSONName] = append(sl, val)

		default:
			val, consumed, err := consumeProtoSingleValue(b, wtype, pf.Kind, pf.Sub)
			if err != nil {
				return nil, err
			}
			b = b[consumed:]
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

func parseProtoMapEntry(entry []byte, valKind ProtoFieldKind, valSub *ProtoDescriptor) (string, any, error) {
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
			v, m, err := consumeProtoSingleValue(b, wtype, valKind, valSub)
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

func consumeProtoSingleValue(b []byte, wtype protowire.Type, kind ProtoFieldKind, sub *ProtoDescriptor) (any, int, error) {
	switch wtype {
	case protowire.VarintType:
		v, m := protowire.ConsumeVarint(b)
		if m < 0 {
			return nil, 0, protowire.ParseError(m)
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
			ts, err := decodeProtoTime(raw)
			return ts, m, err
		case KindIntOrString:
			s, err := decodeProtoIntOrString(raw)
			return s, m, err
		case KindQuantity:
			s, err := decodeProtoQuantity(raw)
			return s, m, err
		case KindRawExtension:
			return string(raw), m, nil
		case KindStruct:
			if sub == nil {
				return string(raw), m, nil
			}
			nested, err := parseProtoMessage(raw, sub)
			return nested, m, err
		default:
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

func decodeProtoIntOrString(raw []byte) (string, error) {
	var typ, intVal int64
	var strVal string
	b := raw
	for len(b) > 0 {
		num, wtype, n := protowire.ConsumeTag(b)
		if n < 0 {
			return "", protowire.ParseError(n)
		}
		b = b[n:]
		switch {
		case num == 1 && wtype == protowire.VarintType:
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return "", protowire.ParseError(m)
			}
			typ = int64(v)
			b = b[m:]
		case num == 2 && wtype == protowire.VarintType:
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return "", protowire.ParseError(m)
			}
			intVal = int64(v)
			b = b[m:]
		case num == 3 && wtype == protowire.BytesType:
			s, m := protowire.ConsumeString(b)
			if m < 0 {
				return "", protowire.ParseError(m)
			}
			strVal = s
			b = b[m:]
		default:
			m := protowire.ConsumeFieldValue(num, wtype, b)
			if m < 0 {
				return "", protowire.ParseError(m)
			}
			b = b[m:]
		}
	}
	if typ == int64(intstr.String) {
		return strVal, nil
	}
	return strconv.FormatInt(intVal, 10), nil
}

func decodeProtoQuantity(raw []byte) (string, error) {
	b := raw
	for len(b) > 0 {
		num, wtype, n := protowire.ConsumeTag(b)
		if n < 0 {
			return "", protowire.ParseError(n)
		}
		b = b[n:]
		if num == 1 && wtype == protowire.BytesType {
			s, m := protowire.ConsumeString(b)
			if m < 0 {
				return "", protowire.ParseError(m)
			}
			return s, nil
		}
		m := protowire.ConsumeFieldValue(num, wtype, b)
		if m < 0 {
			return "", protowire.ParseError(m)
		}
		b = b[m:]
	}
	return "", nil
}

func appendProtoValue(b array.Builder, v any) error {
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
		default:
			return appendJSONValue(b, v)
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
			return appendJSONValue(b, val)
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
		st := builder.Type().(*arrow.StructType)
		for i := 0; i < st.NumFields(); i++ {
			fName := st.Field(i).Name
			fv, exists := m[fName]
			if !exists || fv == nil {
				builder.FieldBuilder(i).AppendNull()
				continue
			}
			if err := appendProtoValue(builder.FieldBuilder(i), fv); err != nil {
				return fmt.Errorf("%s: %w", fName, err)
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
		vb := builder.ValueBuilder()
		for _, elem := range arr {
			if err := appendProtoValue(vb, elem); err != nil {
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
		ib := builder.ItemBuilder()
		for _, k := range keys {
			kb.Append(k)
			if err := appendProtoValue(ib, m[k]); err != nil {
				return fmt.Errorf("map[%s]: %w", k, err)
			}
		}
		return nil

	default:
		return appendJSONValue(b, v)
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
