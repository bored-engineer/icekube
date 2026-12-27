package encoder

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"slices"
	"strconv"
	"unicode/utf16"
	"unicode/utf8"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	kschema "github.com/bored-engineer/icekube/internal/schema"
)

// jsonKind classifies the Arrow builder type for fast dispatch without type assertions on DataType.
type jsonKind uint8

const (
	jsonKindString jsonKind = iota
	jsonKindBool
	jsonKindInt32
	jsonKindInt64
	jsonKindFloat32
	jsonKindFloat64
	jsonKindBinary
	jsonKindTimestamp
	jsonKindStruct
	jsonKindList
	jsonKindMap
)

type jsonFieldPlan struct {
	index  int
	kind   jsonKind
	fields map[string]*jsonFieldPlan // non-nil for jsonKindStruct
	elem   *jsonFieldPlan            // non-nil for jsonKindList and jsonKindMap (item)
}

type jsonPlan struct {
	fields     map[string]*jsonFieldPlan
	colRaw     int // -1 if absent
	colAPIVer  int // -1 if absent
	colKind    int // -1 if absent
}

func newJSONPlan(sc *arrow.Schema) *jsonPlan {
	p := &jsonPlan{
		fields:    make(map[string]*jsonFieldPlan, sc.NumFields()),
		colRaw:    -1,
		colAPIVer: -1,
		colKind:   -1,
	}
	for i := range sc.NumFields() {
		f := sc.Field(i)
		if isMetadataCol(f.Name) {
			continue
		}
		if f.Name == kschema.ColRaw {
			p.colRaw = i
			continue
		}
		if f.Name == "apiVersion" {
			p.colAPIVer = i
		} else if f.Name == "kind" {
			p.colKind = i
		}
		p.fields[f.Name] = buildJSONFieldPlan(i, f.Type)
	}
	return p
}

func buildJSONFieldPlan(index int, dt arrow.DataType) *jsonFieldPlan {
	fp := &jsonFieldPlan{index: index}
	switch t := dt.(type) {
	case *arrow.StringType:
		fp.kind = jsonKindString
	case *arrow.BooleanType:
		fp.kind = jsonKindBool
	case *arrow.Int32Type:
		fp.kind = jsonKindInt32
	case *arrow.Int64Type:
		fp.kind = jsonKindInt64
	case *arrow.Float32Type:
		fp.kind = jsonKindFloat32
	case *arrow.Float64Type:
		fp.kind = jsonKindFloat64
	case *arrow.BinaryType:
		fp.kind = jsonKindBinary
	case *arrow.TimestampType:
		fp.kind = jsonKindTimestamp
	case *arrow.StructType:
		fp.kind = jsonKindStruct
		fp.fields = make(map[string]*jsonFieldPlan, t.NumFields())
		for i := range t.NumFields() {
			sf := t.Field(i)
			fp.fields[sf.Name] = buildJSONFieldPlan(i, sf.Type)
		}
	case *arrow.ListType:
		fp.kind = jsonKindList
		fp.elem = buildJSONFieldPlan(0, t.Elem())
	case *arrow.MapType:
		fp.kind = jsonKindMap
		fp.elem = buildJSONFieldPlan(0, t.ItemType())
	default:
		fp.kind = jsonKindString
	}
	return fp
}

type jsonMapEntry struct {
	key      string
	valStart int
	valEnd   int
}

// jsonDecoder streams raw JSON bytes directly into Arrow builders using a
// precompiled jsonPlan, avoiding intermediate map[string]any / []any trees.
type jsonDecoder struct {
	data       []byte
	pos        int
	strBuf     []byte
	binBuf     []byte
	mapScratch []jsonMapEntry
}

func (d *jsonDecoder) decodeRow(raw []byte, plan *jsonPlan, typeMeta map[string]string, column func(int) array.Builder, row int) error {
	if plan.colRaw >= 0 {
		b := column(plan.colRaw)
		if fill(b, row) {
			b.(*array.StringBuilder).Append(unsafeBytesToString(raw))
		}
	}

	d.data = raw
	d.pos = 0
	d.skipWS()
	if d.pos >= len(d.data) {
		return nil
	}
	if d.data[d.pos] == 'n' {
		if err := d.consumeLiteral("null"); err != nil {
			return err
		}
		d.applyTypeMeta(plan, typeMeta, column, row)
		return nil
	}
	if d.data[d.pos] != '{' {
		return fmt.Errorf("expected JSON object, got %q", d.data[d.pos])
	}
	d.pos++ // consume '{'
	d.skipWS()
	if d.pos < len(d.data) && d.data[d.pos] == '}' {
		d.pos++
		d.applyTypeMeta(plan, typeMeta, column, row)
		return nil
	}
	for {
		keyBytes, _, err := d.readStringBytes()
		if err != nil {
			return err
		}
		d.skipWS()
		if d.pos >= len(d.data) || d.data[d.pos] != ':' {
			return fmt.Errorf("expected ':' after object key")
		}
		d.pos++
		d.skipWS()

		if fp, ok := plan.fields[string(keyBytes)]; ok {
			b := column(fp.index)
			if d.pos < len(d.data) && d.data[d.pos] == 'n' {
				if err := d.consumeLiteral("null"); err != nil {
					return err
				}
			} else if fill(b, row) {
				if err := d.decodeValue(b, fp); err != nil {
					return err
				}
			} else {
				if err := d.skipValue(); err != nil {
					return err
				}
			}
		} else {
			if err := d.skipValue(); err != nil {
				return err
			}
		}

		d.skipWS()
		if d.pos >= len(d.data) {
			return fmt.Errorf("unexpected EOF in JSON object")
		}
		if d.data[d.pos] == ',' {
			d.pos++
			d.skipWS()
			continue
		}
		if d.data[d.pos] == '}' {
			d.pos++
			break
		}
		return fmt.Errorf("expected ',' or '}' in JSON object, got %q", d.data[d.pos])
	}

	d.applyTypeMeta(plan, typeMeta, column, row)
	return nil
}

func (d *jsonDecoder) applyTypeMeta(plan *jsonPlan, typeMeta map[string]string, column func(int) array.Builder, row int) {
	if len(typeMeta) == 0 {
		return
	}
	if plan.colAPIVer >= 0 {
		if v := typeMeta["apiVersion"]; v != "" {
			if b := column(plan.colAPIVer); fill(b, row) {
				b.(*array.StringBuilder).Append(v)
			}
		}
	}
	if plan.colKind >= 0 {
		if v := typeMeta["kind"]; v != "" {
			if b := column(plan.colKind); fill(b, row) {
				b.(*array.StringBuilder).Append(v)
			}
		}
	}
}

func (d *jsonDecoder) decodeValue(b array.Builder, fp *jsonFieldPlan) error {
	if d.pos >= len(d.data) {
		return fmt.Errorf("unexpected EOF reading JSON value")
	}
	c := d.data[d.pos]
	if c == 'n' {
		if err := d.consumeLiteral("null"); err != nil {
			return err
		}
		b.AppendNull()
		return nil
	}

	switch fp.kind {
	case jsonKindString:
		sb := b.(*array.StringBuilder)
		switch c {
		case '"':
			raw, _, err := d.readStringBytes()
			if err != nil {
				return err
			}
			sb.Append(unsafeBytesToString(raw))
		case 't':
			if err := d.consumeLiteral("true"); err != nil {
				return err
			}
			sb.Append("true")
		case 'f':
			if err := d.consumeLiteral("false"); err != nil {
				return err
			}
			sb.Append("false")
		case '{', '[':
			start := d.pos
			if err := d.skipValue(); err != nil {
				return err
			}
			raw := d.data[start:d.pos]
			// Canonicalize nested JSON subtrees (RawExtension, FieldsV1,
			// truncated cycles) so key ordering and escaping match
			// encoding/json and proto_arrow.go byte-for-byte.
			var v any
			dec := json.NewDecoder(bytes.NewReader(raw))
			dec.UseNumber()
			if err := dec.Decode(&v); err != nil {
				return err
			}
			canonical, err := json.Marshal(v)
			if err != nil {
				return err
			}
			sb.Append(unsafeBytesToString(canonical))
		default:
			start := d.pos
			if err := d.skipNumber(); err != nil {
				return err
			}
			sb.Append(unsafeBytesToString(d.data[start:d.pos]))
		}
		return nil

	case jsonKindBool:
		bb := b.(*array.BooleanBuilder)
		switch c {
		case 't':
			if err := d.consumeLiteral("true"); err != nil {
				return err
			}
			bb.Append(true)
		case 'f':
			if err := d.consumeLiteral("false"); err != nil {
				return err
			}
			bb.Append(false)
		default:
			if err := d.skipValue(); err != nil {
				return err
			}
			bb.AppendNull()
		}
		return nil

	case jsonKindInt32:
		ib := b.(*array.Int32Builder)
		if isNumberStart(c) {
			start := d.pos
			if err := d.skipNumber(); err != nil {
				return err
			}
			if n, ok := parseJSONInt64(d.data[start:d.pos]); ok && n >= math.MinInt32 && n <= math.MaxInt32 {
				ib.Append(int32(n))
			} else {
				ib.AppendNull()
			}
		} else {
			if err := d.skipValue(); err != nil {
				return err
			}
			ib.AppendNull()
		}
		return nil

	case jsonKindInt64:
		ib := b.(*array.Int64Builder)
		if isNumberStart(c) {
			start := d.pos
			if err := d.skipNumber(); err != nil {
				return err
			}
			if n, ok := parseJSONInt64(d.data[start:d.pos]); ok {
				ib.Append(n)
			} else {
				ib.AppendNull()
			}
		} else {
			if err := d.skipValue(); err != nil {
				return err
			}
			ib.AppendNull()
		}
		return nil

	case jsonKindFloat32:
		fb := b.(*array.Float32Builder)
		if isNumberStart(c) {
			start := d.pos
			if err := d.skipNumber(); err != nil {
				return err
			}
			if f, err := strconv.ParseFloat(unsafeBytesToString(d.data[start:d.pos]), 64); err == nil {
				fb.Append(float32(f))
			} else {
				fb.AppendNull()
			}
		} else {
			if err := d.skipValue(); err != nil {
				return err
			}
			fb.AppendNull()
		}
		return nil

	case jsonKindFloat64:
		fb := b.(*array.Float64Builder)
		if isNumberStart(c) {
			start := d.pos
			if err := d.skipNumber(); err != nil {
				return err
			}
			if f, err := strconv.ParseFloat(unsafeBytesToString(d.data[start:d.pos]), 64); err == nil {
				fb.Append(f)
			} else {
				fb.AppendNull()
			}
		} else {
			if err := d.skipValue(); err != nil {
				return err
			}
			fb.AppendNull()
		}
		return nil

	case jsonKindBinary:
		bb := b.(*array.BinaryBuilder)
		if c != '"' {
			if err := d.skipValue(); err != nil {
				return err
			}
			bb.AppendNull()
			return nil
		}
		raw, _, err := d.readStringBytes()
		if err != nil {
			return err
		}
		maxDecoded := base64.StdEncoding.DecodedLen(len(raw))
		if cap(d.binBuf) < maxDecoded {
			d.binBuf = make([]byte, maxDecoded)
		} else {
			d.binBuf = d.binBuf[:maxDecoded]
		}
		n, err := base64.StdEncoding.Decode(d.binBuf, raw)
		if err != nil {
			bb.Append(raw)
		} else {
			bb.Append(d.binBuf[:n])
		}
		return nil

	case jsonKindTimestamp:
		tb := b.(*array.TimestampBuilder)
		if c != '"' {
			if err := d.skipValue(); err != nil {
				return err
			}
			tb.AppendNull()
			return nil
		}
		raw, _, err := d.readStringBytes()
		if err != nil {
			return err
		}
		if len(raw) == 0 {
			tb.AppendNull()
			return nil
		}
		ts, err := parseTimestampMicro(unsafeBytesToString(raw))
		if err != nil {
			tb.AppendNull()
			return nil
		}
		tb.Append(ts)
		return nil

	case jsonKindStruct:
		sb := b.(*array.StructBuilder)
		if c != '{' {
			if err := d.skipValue(); err != nil {
				return err
			}
			sb.AppendNull()
			return nil
		}
		sb.Append(true)
		childRow := sb.Len() - 1
		d.pos++ // consume '{'
		d.skipWS()
		if d.pos < len(d.data) && d.data[d.pos] == '}' {
			d.pos++
			return nil
		}
		for {
			keyBytes, _, err := d.readStringBytes()
			if err != nil {
				return err
			}
			d.skipWS()
			if d.pos >= len(d.data) || d.data[d.pos] != ':' {
				return fmt.Errorf("expected ':' after struct key")
			}
			d.pos++
			d.skipWS()

			if childPlan, ok := fp.fields[string(keyBytes)]; ok {
				cb := sb.FieldBuilder(childPlan.index)
				if d.pos < len(d.data) && d.data[d.pos] == 'n' {
					if err := d.consumeLiteral("null"); err != nil {
						return err
					}
				} else if fill(cb, childRow) {
					if err := d.decodeValue(cb, childPlan); err != nil {
						return err
					}
				} else {
					if err := d.skipValue(); err != nil {
						return err
					}
				}
			} else {
				if err := d.skipValue(); err != nil {
					return err
				}
			}

			d.skipWS()
			if d.pos >= len(d.data) {
				return fmt.Errorf("unexpected EOF in JSON struct")
			}
			if d.data[d.pos] == ',' {
				d.pos++
				d.skipWS()
				continue
			}
			if d.data[d.pos] == '}' {
				d.pos++
				return nil
			}
			return fmt.Errorf("expected ',' or '}' in JSON struct, got %q", d.data[d.pos])
		}

	case jsonKindList:
		lb := b.(*array.ListBuilder)
		if c != '[' {
			if err := d.skipValue(); err != nil {
				return err
			}
			lb.AppendNull()
			return nil
		}
		lb.Append(true)
		vb := lb.ValueBuilder()
		d.pos++ // consume '['
		d.skipWS()
		if d.pos < len(d.data) && d.data[d.pos] == ']' {
			d.pos++
			return nil
		}
		for {
			if err := d.decodeValue(vb, fp.elem); err != nil {
				return err
			}
			d.skipWS()
			if d.pos >= len(d.data) {
				return fmt.Errorf("unexpected EOF in JSON array")
			}
			if d.data[d.pos] == ',' {
				d.pos++
				d.skipWS()
				continue
			}
			if d.data[d.pos] == ']' {
				d.pos++
				return nil
			}
			return fmt.Errorf("expected ',' or ']' in JSON array, got %q", d.data[d.pos])
		}

	case jsonKindMap:
		mb := b.(*array.MapBuilder)
		if c != '{' {
			if err := d.skipValue(); err != nil {
				return err
			}
			mb.AppendNull()
			return nil
		}
		mb.Append(true)
		d.pos++ // consume '{'
		d.skipWS()
		if d.pos < len(d.data) && d.data[d.pos] == '}' {
			d.pos++
			return nil
		}

		// Save slice base so nested maps can share d.mapScratch safely.
		base := len(d.mapScratch)
		sorted := true
		var prevKey string
		for {
			keyBytes, escaped, err := d.readStringBytes()
			if err != nil {
				d.mapScratch = d.mapScratch[:base]
				return err
			}
			var key string
			if escaped {
				key = string(keyBytes)
			} else {
				key = unsafeBytesToString(keyBytes)
			}
			if len(d.mapScratch) > base && key < prevKey {
				sorted = false
			}
			prevKey = key

			d.skipWS()
			if d.pos >= len(d.data) || d.data[d.pos] != ':' {
				d.mapScratch = d.mapScratch[:base]
				return fmt.Errorf("expected ':' after map key")
			}
			d.pos++
			d.skipWS()
			valStart := d.pos
			if err := d.skipValue(); err != nil {
				d.mapScratch = d.mapScratch[:base]
				return err
			}
			d.mapScratch = append(d.mapScratch, jsonMapEntry{
				key:      key,
				valStart: valStart,
				valEnd:   d.pos,
			})

			d.skipWS()
			if d.pos >= len(d.data) {
				d.mapScratch = d.mapScratch[:base]
				return fmt.Errorf("unexpected EOF in JSON map")
			}
			if d.data[d.pos] == ',' {
				d.pos++
				d.skipWS()
				continue
			}
			if d.data[d.pos] == '}' {
				d.pos++
				break
			}
			d.mapScratch = d.mapScratch[:base]
			return fmt.Errorf("expected ',' or '}' in JSON map, got %q", d.data[d.pos])
		}

		endPos := d.pos
		entries := d.mapScratch[base:]
		if !sorted {
			slices.SortFunc(entries, func(a, b jsonMapEntry) int {
				if a.key < b.key {
					return -1
				}
				if a.key > b.key {
					return 1
				}
				return 0
			})
		}

		kb := mb.KeyBuilder().(*array.StringBuilder)
		ib := mb.ItemBuilder()
		for i := range entries {
			kb.Append(entries[i].key)
			d.pos = entries[i].valStart
			if err := d.decodeValue(ib, fp.elem); err != nil {
				d.mapScratch = d.mapScratch[:base]
				return err
			}
		}
		d.mapScratch = d.mapScratch[:base]
		d.pos = endPos
		return nil

	default:
		return fmt.Errorf("unsupported jsonKind %d", fp.kind)
	}
}

func (d *jsonDecoder) skipWS() {
	data := d.data
	i := d.pos
	for i < len(data) {
		switch data[i] {
		case ' ', '\t', '\r', '\n':
			i++
		default:
			d.pos = i
			return
		}
	}
	d.pos = i
}

func (d *jsonDecoder) consumeLiteral(lit string) error {
	if d.pos+len(lit) > len(d.data) || string(d.data[d.pos:d.pos+len(lit)]) != lit {
		return fmt.Errorf("invalid JSON literal at offset %d", d.pos)
	}
	d.pos += len(lit)
	return nil
}

// readStringBytes parses a JSON string starting at '"'. If no escapes are
// present, it returns a zero-copy subslice of d.data with escaped=false.
func (d *jsonDecoder) readStringBytes() ([]byte, bool, error) {
	data := d.data
	if d.pos >= len(data) || data[d.pos] != '"' {
		return nil, false, fmt.Errorf("expected '\"' at offset %d", d.pos)
	}
	start := d.pos + 1
	i := start
	for i < len(data) {
		c := data[i]
		if c == '"' {
			d.pos = i + 1
			return data[start:i], false, nil
		}
		if c == '\\' {
			return d.readEscapedString(start, i)
		}
		if c < 0x20 {
			return nil, false, fmt.Errorf("invalid control character 0x%02x in JSON string", c)
		}
		i++
	}
	return nil, false, fmt.Errorf("unterminated JSON string")
}

func (d *jsonDecoder) readEscapedString(start, slash int) ([]byte, bool, error) {
	data := d.data
	buf := append(d.strBuf[:0], data[start:slash]...)
	i := slash
	for i < len(data) {
		c := data[i]
		if c == '"' {
			d.strBuf = buf
			d.pos = i + 1
			return buf, true, nil
		}
		if c != '\\' {
			if c < 0x20 {
				return nil, true, fmt.Errorf("invalid control character 0x%02x in JSON string", c)
			}
			buf = append(buf, c)
			i++
			continue
		}
		i++
		if i >= len(data) {
			return nil, true, fmt.Errorf("unterminated escape in JSON string")
		}
		switch data[i] {
		case '"', '\\', '/':
			buf = append(buf, data[i])
			i++
		case 'b':
			buf = append(buf, '\b')
			i++
		case 'f':
			buf = append(buf, '\f')
			i++
		case 'n':
			buf = append(buf, '\n')
			i++
		case 'r':
			buf = append(buf, '\r')
			i++
		case 't':
			buf = append(buf, '\t')
			i++
		case 'u':
			if i+5 > len(data) {
				return nil, true, fmt.Errorf("truncated \\u escape in JSON string")
			}
			r1, ok := parseHex4(data[i+1 : i+5])
			if !ok {
				return nil, true, fmt.Errorf("invalid \\u escape in JSON string")
			}
			i += 5
			if utf16.IsSurrogate(r1) && i+6 <= len(data) && data[i] == '\\' && data[i+1] == 'u' {
				if r2, ok := parseHex4(data[i+2 : i+6]); ok {
					dec := utf16.DecodeRune(r1, r2)
					if dec != utf8.RuneError {
						buf = utf8.AppendRune(buf, dec)
						i += 6
						continue
					}
				}
			}
			buf = utf8.AppendRune(buf, r1)
		default:
			return nil, true, fmt.Errorf("invalid escape \\%c in JSON string", data[i])
		}
	}
	return nil, true, fmt.Errorf("unterminated JSON string")
}

func (d *jsonDecoder) skipValue() error {
	d.skipWS()
	if d.pos >= len(d.data) {
		return fmt.Errorf("unexpected EOF skipping JSON value")
	}
	switch d.data[d.pos] {
	case '"':
		return d.skipString()
	case '{':
		d.pos++
		d.skipWS()
		if d.pos < len(d.data) && d.data[d.pos] == '}' {
			d.pos++
			return nil
		}
		for {
			if err := d.skipString(); err != nil {
				return err
			}
			d.skipWS()
			if d.pos >= len(d.data) || d.data[d.pos] != ':' {
				return fmt.Errorf("expected ':' in JSON object")
			}
			d.pos++
			if err := d.skipValue(); err != nil {
				return err
			}
			d.skipWS()
			if d.pos >= len(d.data) {
				return fmt.Errorf("unexpected EOF in JSON object")
			}
			if d.data[d.pos] == ',' {
				d.pos++
				d.skipWS()
				continue
			}
			if d.data[d.pos] == '}' {
				d.pos++
				return nil
			}
			return fmt.Errorf("expected ',' or '}' in JSON object")
		}
	case '[':
		d.pos++
		d.skipWS()
		if d.pos < len(d.data) && d.data[d.pos] == ']' {
			d.pos++
			return nil
		}
		for {
			if err := d.skipValue(); err != nil {
				return err
			}
			d.skipWS()
			if d.pos >= len(d.data) {
				return fmt.Errorf("unexpected EOF in JSON array")
			}
			if d.data[d.pos] == ',' {
				d.pos++
				continue
			}
			if d.data[d.pos] == ']' {
				d.pos++
				return nil
			}
			return fmt.Errorf("expected ',' or ']' in JSON array")
		}
	case 't':
		return d.consumeLiteral("true")
	case 'f':
		return d.consumeLiteral("false")
	case 'n':
		return d.consumeLiteral("null")
	default:
		return d.skipNumber()
	}
}

func (d *jsonDecoder) skipString() error {
	data := d.data
	if d.pos >= len(data) || data[d.pos] != '"' {
		return fmt.Errorf("expected '\"' at offset %d", d.pos)
	}
	i := d.pos + 1
	for i < len(data) {
		c := data[i]
		if c == '"' {
			d.pos = i + 1
			return nil
		}
		if c == '\\' {
			i += 2
			continue
		}
		i++
	}
	return fmt.Errorf("unterminated JSON string")
}

func (d *jsonDecoder) skipNumber() error {
	data := d.data
	start := d.pos
	if d.pos < len(data) && data[d.pos] == '-' {
		d.pos++
	}
	if d.pos >= len(data) || data[d.pos] < '0' || data[d.pos] > '9' {
		return fmt.Errorf("invalid JSON number at offset %d", start)
	}
	for d.pos < len(data) && data[d.pos] >= '0' && data[d.pos] <= '9' {
		d.pos++
	}
	if d.pos < len(data) && data[d.pos] == '.' {
		d.pos++
		if d.pos >= len(data) || data[d.pos] < '0' || data[d.pos] > '9' {
			return fmt.Errorf("invalid JSON number fraction at offset %d", start)
		}
		for d.pos < len(data) && data[d.pos] >= '0' && data[d.pos] <= '9' {
			d.pos++
		}
	}
	if d.pos < len(data) && (data[d.pos] == 'e' || data[d.pos] == 'E') {
		d.pos++
		if d.pos < len(data) && (data[d.pos] == '+' || data[d.pos] == '-') {
			d.pos++
		}
		if d.pos >= len(data) || data[d.pos] < '0' || data[d.pos] > '9' {
			return fmt.Errorf("invalid JSON number exponent at offset %d", start)
		}
		for d.pos < len(data) && data[d.pos] >= '0' && data[d.pos] <= '9' {
			d.pos++
		}
	}
	return nil
}

func parseJSONInt64(raw []byte) (int64, bool) {
	s := unsafeBytesToString(raw)
	if i, err := strconv.ParseInt(s, 10, 64); err == nil {
		return i, true
	}
	// Integers may also be written like 5.0 or 1e3.
	q, ok := new(big.Rat).SetString(s)
	if !ok || !q.IsInt() || !q.Num().IsInt64() {
		return 0, false
	}
	return q.Num().Int64(), true
}

func isNumberStart(c byte) bool {
	return c == '-' || (c >= '0' && c <= '9')
}

func parseHex4(b []byte) (rune, bool) {
	var r rune
	for i := range 4 {
		c := b[i]
		r <<= 4
		switch {
		case c >= '0' && c <= '9':
			r |= rune(c - '0')
		case c >= 'a' && c <= 'f':
			r |= rune(c - 'a' + 10)
		case c >= 'A' && c <= 'F':
			r |= rune(c - 'A' + 10)
		default:
			return 0, false
		}
	}
	return r, true
}

func unsafeBytesToString(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	return unsafe.String(unsafe.SliceData(b), len(b))
}
