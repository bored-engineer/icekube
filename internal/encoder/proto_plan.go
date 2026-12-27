package encoder

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strconv"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"google.golang.org/protobuf/encoding/protowire"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// Objects are decoded from protobuf straight into the Arrow builders. Resources have more
// than a thousand columns of which an object only sets a few, so columns without a value are
// left behind, and only catch up, with many NULLs at once, when they get their next value or
// at the end of the batch. See fill and settle.

// ErrNeedsJSON is returned for objects that cannot be decoded from protobuf without losing
// data, because they use a field that the compiled descriptor does not have.
var ErrNeedsJSON = errors.New("object cannot be decoded from protobuf")

// messagePlan says where the fields of a protobuf message go in an Arrow struct (or in the
// top-level columns). It is made once for each place of a message in the schema.
type messagePlan struct {
	fields   []*fieldPlan // by field number, nil if unknown
	constant []constantColumn
}

type constantColumn struct {
	column int
	value  string
}

type fieldPlan struct {
	*ProtoField
	column int              // -1 if the schema lacks the field
	inline *messagePlan     // of a message whose fields belong to the parent
	value  valuePlan        // of the field, or the elements of a list or map
	parse  *ProtoDescriptor // only this field, if it has to take the detour of parseProtoMessage
	typ    arrow.DataType
}

type valuePlan struct {
	kind   ProtoFieldKind
	scalar reflect.Kind
	sub    *messagePlan
}

// newMessagePlan returns the plan for messages of desc. Of columns with the same name as a
// field, columnOf returns the index and type.
func newMessagePlan(desc *ProtoDescriptor, columnOf func(name string) (int, arrow.DataType)) *messagePlan {
	plan := &messagePlan{}
	for _, name := range []string{"apiVersion", "kind"} {
		if value, ok := desc.TypeMeta[name]; ok {
			if column, typ := columnOf(name); column >= 0 && typ.ID() == arrow.STRING {
				plan.constant = append(plan.constant, constantColumn{column, value})
			}
		}
	}
	for num, pf := range desc.Fields {
		for len(plan.fields) <= int(num) {
			plan.fields = append(plan.fields, nil)
		}
		f := &fieldPlan{ProtoField: pf, column: -1}
		plan.fields[num] = f
		if pf.Inline && pf.Kind == KindStruct && pf.Sub != nil {
			f.inline = newMessagePlan(pf.Sub, columnOf)
			continue
		}
		if f.column, f.typ = columnOf(pf.JSONName); f.column < 0 {
			continue
		}
		ok := false
		switch typ := f.typ.(type) {
		case *arrow.ListType:
			if pf.Kind == KindSlice {
				f.value, ok = newValuePlan(pf.ElemKind, pf.ScalarKind, pf.Sub, typ.Elem())
			}
		case *arrow.MapType:
			if pf.Kind == KindMap && typ.KeyType().ID() == arrow.STRING {
				f.value, ok = newValuePlan(pf.ElemKind, pf.ScalarKind, pf.Sub, typ.ItemType())
			}
		default:
			if pf.Kind != KindSlice && pf.Kind != KindMap {
				f.value, ok = newValuePlan(pf.Kind, pf.ScalarKind, pf.Sub, typ)
			}
		}
		if !ok {
			f.parse = &ProtoDescriptor{Fields: map[protowire.Number]*ProtoField{num: pf}}
		}
	}
	return plan
}

// newValuePlan returns false if values cannot be written to typ directly.
func newValuePlan(kind ProtoFieldKind, scalar reflect.Kind, sub *ProtoDescriptor, typ arrow.DataType) (valuePlan, bool) {
	v := valuePlan{kind: kind, scalar: scalar}
	switch kind {
	case KindStruct:
		st, ok := typ.(*arrow.StructType)
		if !ok || sub == nil {
			return v, false
		}
		v.sub = newMessagePlan(sub, func(name string) (int, arrow.DataType) {
			if i, ok := st.FieldIdx(name); ok {
				return i, st.Field(i).Type
			}
			return -1, nil
		})
		return v, true
	case KindTime:
		return v, typ.ID() == arrow.TIMESTAMP
	case KindIntOrString, KindQuantity, KindRawExtension:
		return v, typ.ID() == arrow.STRING
	case KindScalar:
		switch scalar {
		case reflect.String:
			return v, typ.ID() == arrow.STRING
		case reflect.Slice: // of bytes
			return v, typ.ID() == arrow.BINARY
		case reflect.Bool:
			return v, typ.ID() == arrow.BOOL
		case reflect.Int, reflect.Int32, reflect.Int64:
			return v, typ.ID() == arrow.INT32 || typ.ID() == arrow.INT64
		}
	}
	return v, false
}

// protoDecoder appends messages to builders.
type protoDecoder struct {
	strict  bool // whether unknown fields are an error instead of being ignored
	entries []mapEntry
}

type mapEntry struct {
	key, value []byte
	wtype      protowire.Type // of the value, which is missing if negative
}

// fill makes b ready for the value of the given row by adding NULL for all rows left out.
// It returns false if there is a value already.
func fill(b array.Builder, row int) bool {
	n := b.Len()
	if n < row {
		b.AppendNulls(row - n)
	}
	return n <= row
}

// settle adds the NULLs that are still missing to b, which is to have n values, and to
// everything below it.
func settle(b array.Builder, n int) {
	if missing := n - b.Len(); missing > 0 {
		b.AppendNulls(missing)
	}
	switch b := b.(type) {
	case *array.StructBuilder:
		for i := range b.NumField() {
			settle(b.FieldBuilder(i), n)
		}
	case *array.ListBuilder:
		settle(b.ValueBuilder(), b.ValueBuilder().Len())
	case *array.MapBuilder:
		settle(b.ItemBuilder(), b.KeyBuilder().Len())
	}
}

// message appends the fields of raw to the columns, of which each gets a value for row at
// most.
func (d *protoDecoder) message(raw []byte, plan *messagePlan, column func(int) array.Builder, row int) error {
	if err := d.fields(raw, plan, column, row); err != nil {
		return err
	}
	for _, c := range plan.constant {
		if b := column(c.column); fill(b, row) {
			b.(*array.StringBuilder).Append(c.value)
		}
	}
	return nil
}

func (d *protoDecoder) fields(raw []byte, plan *messagePlan, column func(int) array.Builder, row int) error {
	for b := raw; len(b) > 0; {
		num, wtype, n := protowire.ConsumeTag(b)
		if n < 0 {
			return protowire.ParseError(n)
		}
		tag := b[:n]
		size := protowire.ConsumeFieldValue(num, wtype, b[n:])
		if size < 0 {
			return protowire.ParseError(size)
		}
		value := b[n : n+size]
		start := b
		b = b[n+size:]

		var f *fieldPlan
		if int(num) < len(plan.fields) {
			f = plan.fields[num]
		}
		switch {
		case f == nil:
			if d.strict {
				return fmt.Errorf("%w: unknown field %d", ErrNeedsJSON, num)
			}
			continue
		case f.inline != nil:
			value, err := bytesValue(value, wtype)
			if err != nil {
				return err
			}
			if err := d.message(value, f.inline, column, row); err != nil {
				return err
			}
			continue
		case f.column < 0:
			continue
		}

		repeated := f.Kind == KindSlice || f.Kind == KindMap
		if repeated {
			// Encoders write the elements next to each other.
			for bytes.HasPrefix(b, tag) {
				size := protowire.ConsumeFieldValue(num, wtype, b[n:])
				if size < 0 {
					return protowire.ParseError(size)
				}
				b = b[n+size:]
			}
		} else if f.OmitZero && f.Kind == KindScalar && isZeroWire(value, wtype) {
			// Unset, and NULL or absent in rows decoded from JSON.
			continue
		}
		builder := column(f.column)
		if !fill(builder, row) {
			// Valid, but not how Kubernetes encodes objects.
			return fmt.Errorf("%w: field %d occurs again", ErrNeedsJSON, num)
		}
		all := start[:len(start)-len(b)]
		var err error
		switch {
		case f.parse != nil:
			err = d.viaValues(builder, f, all)
		case f.Kind == KindSlice:
			err = d.list(builder.(*array.ListBuilder), f, all, n)
		case f.Kind == KindMap:
			err = d.mapping(builder.(*array.MapBuilder), f, all, n)
		default:
			err = d.value(builder, &f.value, wtype, value)
		}
		if err != nil {
			return fmt.Errorf("%s: %w", f.JSONName, err)
		}
	}
	return nil
}

// viaValues handles fields whose column has another shape, such as those stored as JSON.
func (d *protoDecoder) viaValues(b array.Builder, f *fieldPlan, raw []byte) error {
	values, err := parseProtoMessage(raw, f.parse, d.strict)
	if err != nil {
		return err
	}
	return appendProtoValue(b, f.typ, values[f.JSONName])
}

// list appends all elements in raw, each of which follows a tag of tagSize bytes.
func (d *protoDecoder) list(b *array.ListBuilder, f *fieldPlan, raw []byte, tagSize int) error {
	b.Append(true)
	elements := b.ValueBuilder()
	for len(raw) > 0 {
		num, wtype, _ := protowire.ConsumeTag(raw)
		size := protowire.ConsumeFieldValue(num, wtype, raw[tagSize:])
		value := raw[tagSize : tagSize+size]
		raw = raw[tagSize+size:]
		if f.value.kind == KindScalar && wtype == protowire.BytesType && isPackableScalarKind(f.value.scalar) {
			packed, err := bytesValue(value, wtype)
			if err != nil {
				return err
			}
			for len(packed) > 0 {
				_, n := protowire.ConsumeVarint(packed)
				if n < 0 {
					return protowire.ParseError(n)
				}
				if err := d.value(elements, &f.value, protowire.VarintType, packed[:n]); err != nil {
					return err
				}
				packed = packed[n:]
			}
			continue
		}
		if err := d.value(elements, &f.value, wtype, value); err != nil {
			return err
		}
	}
	return nil
}

// mapping appends all entries in raw, each of which follows a tag of tagSize bytes, sorted by
// their keys.
func (d *protoDecoder) mapping(b *array.MapBuilder, f *fieldPlan, raw []byte, tagSize int) error {
	// The values may have maps themselves, which use the space after these entries.
	first := len(d.entries)
	defer func() { d.entries = d.entries[:first] }()
	for len(raw) > 0 {
		num, wtype, _ := protowire.ConsumeTag(raw)
		size := protowire.ConsumeFieldValue(num, wtype, raw[tagSize:])
		entry, err := parseMapEntry(raw[tagSize:tagSize+size], wtype)
		if err != nil {
			return err
		}
		raw = raw[tagSize+size:]
		d.entries = append(d.entries, entry)
	}
	entries := d.entries[first:]
	byKey := func(a, b mapEntry) int { return bytes.Compare(a.key, b.key) }
	if !slices.IsSortedFunc(entries, byKey) {
		slices.SortStableFunc(entries, byKey)
	}

	b.Append(true)
	keys, items := b.KeyBuilder().(*array.StringBuilder), b.ItemBuilder()
	for i, entry := range entries {
		if i+1 < len(entries) && bytes.Equal(entry.key, entries[i+1].key) {
			continue // The last one counts.
		}
		keys.BinaryBuilder.Append(entry.key)
		if entry.wtype < 0 {
			items.AppendNull()
		} else if err := d.value(items, &f.value, entry.wtype, entry.value); err != nil {
			return fmt.Errorf("map[%s]: %w", entry.key, err)
		}
	}
	return nil
}

func parseMapEntry(raw []byte, wtype protowire.Type) (mapEntry, error) {
	entry := mapEntry{wtype: -1}
	b, err := bytesValue(raw, wtype)
	for err == nil && len(b) > 0 {
		num, wtype, n := protowire.ConsumeTag(b)
		if n < 0 {
			return entry, protowire.ParseError(n)
		}
		size := protowire.ConsumeFieldValue(num, wtype, b[n:])
		if size < 0 {
			return entry, protowire.ParseError(size)
		}
		switch num {
		case 1:
			entry.key, err = bytesValue(b[n:n+size], wtype)
		case 2:
			entry.value, entry.wtype = b[n:n+size], wtype
		}
		b = b[n+size:]
	}
	return entry, err
}

// value appends a single value, whose tag is not part of raw.
func (d *protoDecoder) value(b array.Builder, plan *valuePlan, wtype protowire.Type, raw []byte) error {
	if plan.kind == KindScalar && plan.scalar != reflect.String && plan.scalar != reflect.Slice {
		if wtype != protowire.VarintType {
			return fmt.Errorf("unexpected wire type %d", wtype)
		}
		v, n := protowire.ConsumeVarint(raw)
		if n < 0 {
			return protowire.ParseError(n)
		}
		switch b := b.(type) {
		case *array.BooleanBuilder:
			b.Append(v != 0)
		case *array.Int64Builder:
			b.Append(int64(v))
		case *array.Int32Builder:
			// NULL rather than a wrapped around, wrong value.
			if n := int64(v); n >= math.MinInt32 && n <= math.MaxInt32 {
				b.Append(int32(n))
			} else {
				b.AppendNull()
			}
		default:
			return fmt.Errorf("unsupported arrow builder type %T", b)
		}
		return nil
	}

	raw, err := bytesValue(raw, wtype)
	if err != nil {
		return err
	}
	switch plan.kind {
	case KindStruct:
		b := b.(*array.StructBuilder)
		row := b.Len()
		b.Append(true)
		return d.message(raw, plan.sub, b.FieldBuilder, row)
	case KindTime:
		if len(raw) == 0 {
			// Kubernetes encodes a zero metav1.Time as an empty message (JSON null).
			b.AppendNull()
			return nil
		}
		ts, err := decodeProtoTime(raw)
		if err != nil {
			return err
		}
		b.(*array.TimestampBuilder).Append(ts)
		return nil
	case KindIntOrString:
		typ, number, text, err := parseProtoIntOrString(raw)
		if err != nil {
			return err
		}
		if typ != int64(intstr.String) {
			text = strconv.AppendInt(make([]byte, 0, 20), number, 10)
		}
		b.(*array.StringBuilder).BinaryBuilder.Append(text)
		return nil
	case KindQuantity, KindRawExtension:
		text, err := firstBytesField(raw)
		if err != nil {
			return err
		}
		if plan.kind == KindRawExtension && len(text) == 0 {
			b.AppendNull()
			return nil
		}
		b.(*array.StringBuilder).BinaryBuilder.Append(text)
		return nil
	}
	switch b := b.(type) {
	case *array.StringBuilder:
		b.BinaryBuilder.Append(raw)
	case *array.BinaryBuilder:
		b.Append(raw)
	default:
		return fmt.Errorf("unsupported arrow builder type %T", b)
	}
	return nil
}

// bytesValue returns the content of a length-delimited value.
func bytesValue(raw []byte, wtype protowire.Type) ([]byte, error) {
	if wtype != protowire.BytesType {
		return nil, fmt.Errorf("unexpected wire type %d", wtype)
	}
	v, n := protowire.ConsumeBytes(raw)
	return v, protowire.ParseError(min(n, 0))
}

// isZeroWire reports whether a scalar has its zero value.
func isZeroWire(raw []byte, wtype protowire.Type) bool {
	switch wtype {
	case protowire.VarintType, protowire.BytesType: // the number, or the length
		v, _ := binary.Uvarint(raw)
		return v == 0
	default:
		return !slices.ContainsFunc(raw, func(b byte) bool { return b != 0 })
	}
}
