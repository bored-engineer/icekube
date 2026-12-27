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
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/bored-engineer/icekube/internal/batch"
	"github.com/bored-engineer/icekube/internal/bufpool"
	kschema "github.com/bored-engineer/icekube/internal/schema"
)

type encoderPlanKey struct {
	iceSchema *iceberg.Schema
	protoDesc *ProtoDescriptor
}

type cachedEncoderPlan struct {
	arrowSchema  *arrow.Schema
	protoPlan    *messagePlan
	colCluster   int
	colUID       int
	colRV        int
	colOp        int
	colSynthetic int
	colTS        int
}

var (
	encoderPlanMu    sync.Mutex
	encoderPlanCache = make(map[encoderPlanKey]*cachedEncoderPlan)
)

// BatchEncoder converts micro-batches of raw Kubernetes Protobuf or JSON events
// into Arrow RecordBatches aligned with an Iceberg table schema.
type BatchEncoder struct {
	iceSchema    *iceberg.Schema
	arrowSchema  *arrow.Schema
	protoDesc    *ProtoDescriptor
	alloc        memory.Allocator
	typeMeta     map[string]any // apiVersion/kind defaults, see SetGVK
	opaqueMicros int64
	rvOffset     int64 // see SetRVOffset

	colCluster   int
	colUID       int
	colRV        int
	colOp        int
	colSynthetic int
	colTS        int

	builder *array.RecordBuilder // without rows, or nil

	protoPlan *messagePlan // nil without protoDesc
	proto     protoDecoder
}

// NewBatchEncoder constructs a BatchEncoder for the given Iceberg schema and
// optional compiled ProtoDescriptor (may be nil for CRDs / JSON-only streams).
func NewBatchEncoder(iceSchema *iceberg.Schema, protoDesc *ProtoDescriptor) (*BatchEncoder, error) {
	key := encoderPlanKey{iceSchema: iceSchema, protoDesc: protoDesc}
	encoderPlanMu.Lock()
	cached := encoderPlanCache[key]
	encoderPlanMu.Unlock()

	if cached == nil {
		arrowSchema, err := table.SchemaToArrowSchema(iceSchema, nil, true, false)
		if err != nil {
			return nil, fmt.Errorf("convert iceberg schema to arrow: %w", err)
		}
		var protoPlan *messagePlan
		if protoDesc != nil {
			protoPlan = newMessagePlan(protoDesc, func(name string) (int, arrow.DataType) {
				if indices := arrowSchema.FieldIndices(name); len(indices) > 0 && !isMetadataCol(name) {
					return indices[0], arrowSchema.Field(indices[0]).Type
				}
				return -1, nil
			})
		}
		idxOf := func(name string) int {
			if indices := arrowSchema.FieldIndices(name); len(indices) > 0 {
				return indices[0]
			}
			return -1
		}
		cached = &cachedEncoderPlan{
			arrowSchema:  arrowSchema,
			protoPlan:    protoPlan,
			colCluster:   idxOf(kschema.ColCluster),
			colUID:       idxOf(kschema.ColUID),
			colRV:        idxOf(kschema.ColRV),
			colOp:        idxOf(kschema.ColOp),
			colSynthetic: idxOf(kschema.ColSynthetic),
			colTS:        idxOf(kschema.ColTS),
		}
		encoderPlanMu.Lock()
		if len(encoderPlanCache) >= 256 {
			clear(encoderPlanCache)
		}
		encoderPlanCache[key] = cached
		encoderPlanMu.Unlock()
	}

	return &BatchEncoder{
		iceSchema:    iceSchema,
		arrowSchema:  cached.arrowSchema,
		protoDesc:    protoDesc,
		alloc:        bufpool.Default,
		colCluster:   cached.colCluster,
		colUID:       cached.colUID,
		colRV:        cached.colRV,
		colOp:        cached.colOp,
		colSynthetic: cached.colSynthetic,
		colTS:        cached.colTS,
		protoPlan:    cached.protoPlan,
	}, nil
}

// RejectUnknownFields makes Encode return ErrNeedsJSON for protobuf objects with fields that
// the descriptor lacks, instead of dropping those. Use it if FindMissingProtoFields has any.
func (e *BatchEncoder) RejectUnknownFields() { e.proto.strict = true }

// SetGVK sets the apiVersion and kind written for objects whose payload omits
// them. Protobuf messages never carry TypeMeta, and items of typed JSON lists
// (e.g. PodList) leave it out.
func (e *BatchEncoder) SetGVK(gvk schema.GroupVersionKind) {
	apiVersion, kind := gvk.ToAPIVersionAndKind()
	e.typeMeta = map[string]any{"apiVersion": apiVersion, "kind": kind}
}

// SetRVOffset sets the value added to every resourceVersion written to __rv. It
// keeps __rv increasing after a cluster's own resourceVersions went backwards.
func (e *BatchEncoder) SetRVOffset(offset int64) {
	e.rvOffset = offset
}

// SetOpaqueClock sets the opaque-RV monotonic clock directly (e.g. resetting to
// the committed checkpoint before retrying an aborted resync).
func (e *BatchEncoder) SetOpaqueClock(last int64) { e.opaqueMicros = last }

// UseOpaqueOrdering marks a stream opaque even if its first opaque token
// was a bookmark or list cursor. Zero is reserved for numeric ordering.
func (e *BatchEncoder) UseOpaqueOrdering() { e.ResumeOpaqueClock(1) }

// ResumeOpaqueClock preserves watch order when resource versions cannot
// be compared numerically, including across restarts and resync chunks.
func (e *BatchEncoder) ResumeOpaqueClock(last int64) { e.opaqueMicros = max(e.opaqueMicros, last) }
func (e *BatchEncoder) OpaqueClock() int64           { return e.opaqueMicros }

// ArrowSchema returns the Arrow schema produced by this encoder.
func (e *BatchEncoder) ArrowSchema() *arrow.Schema {
	return e.arrowSchema
}

// Encode converts a slice of Events into a single arrow.RecordBatch.
// Callers must call rec.Release() when done, after which its memory is used for other records.
func (e *BatchEncoder) Encode(cluster string, syncedAt time.Time, events []batch.Event) (arrow.RecordBatch, error) {
	// Resources have more than a thousand builders, so keep them unless there is an error.
	rb := e.builder
	if rb == nil {
		rb = array.NewRecordBuilder(e.alloc, e.arrowSchema)
	}
	e.builder = nil

	syncedTS := arrow.Timestamp(syncedAt.UTC().UnixMicro())

	// Adds the values that rows decoded from protobuf left out, see proto_plan.go.
	settleRows := func(n int) {
		for i, column := range rb.Fields() {
			if !isMetadataCol(e.arrowSchema.Field(i).Name) {
				settle(column, n)
			}
		}
	}
	unsettled := false

	clusterBldr := rb.Field(e.colCluster).(*array.StringBuilder)
	uidBldr := rb.Field(e.colUID).(*array.StringBuilder)
	rvBldr := rb.Field(e.colRV).(*array.Int64Builder)
	opBldr := rb.Field(e.colOp).(*array.StringBuilder)
	synBldr := rb.Field(e.colSynthetic).(*array.BooleanBuilder)
	tsBldr := rb.Field(e.colTS).(*array.TimestampBuilder)

	for row, ev := range events {
		// 1. Write the 6 required metadata columns.
		clusterBldr.Append(cluster)
		uidBldr.Append(ev.UID)
		var rv int64
		// Once a stream has opaque versions even numeric-looking tokens
		// are opaque. Zero sorts ahead of numeric history in live views.
		if e.opaqueMicros == 0 {
			rv = batch.OrderedRV(ev.ResourceVersion, e.rvOffset)
		}
		rvBldr.Append(rv)
		opBldr.Append(ev.Op)
		synBldr.Append(ev.Synthetic)
		ts := syncedTS
		if rv == 0 {
			ts = max(ts, arrow.Timestamp(e.opaqueMicros+1))
		}
		if rv == 0 {
			e.opaqueMicros = int64(ts)
		}
		tsBldr.Append(ts)

		// 2. Write Kubernetes object payload columns (all NULL for synthetic DELETED tombstones).
		isProto := ev.ContentType == batch.ContentTypeProtobuf && e.protoDesc != nil
		if unsettled && !isProto {
			settleRows(row)
			unsettled = false
		}
		switch {
		case len(ev.Raw) == 0:
			if unsettled {
				continue
			}
			for i := 0; i < e.arrowSchema.NumFields(); i++ {
				if isMetadataCol(e.arrowSchema.Field(i).Name) {
					continue
				}
				rb.Field(i).AppendNull()
			}
		case isProto:
			unsettled = true
			if err := e.proto.message(ev.Raw, e.protoPlan, rb.Field, row); err != nil {
				return nil, fmt.Errorf("encode protobuf event uid=%s: %w", ev.UID, err)
			}
		default:
			var obj map[string]any
			if len(ev.Raw) > 0 {
				dec := json.NewDecoder(bytes.NewReader(ev.Raw))
				dec.UseNumber()
				if err := dec.Decode(&obj); err != nil {
					return nil, fmt.Errorf("unmarshal json event uid=%s: %w", ev.UID, err)
				}
			}
			for i := 0; i < e.arrowSchema.NumFields(); i++ {
				name := e.arrowSchema.Field(i).Name
				if isMetadataCol(name) {
					continue
				}
				if name == kschema.ColRaw {
					rb.Field(i).(*array.StringBuilder).Append(string(ev.Raw))
					continue
				}
				val, ok := obj[name]
				if !ok || val == nil {
					val = e.typeMeta[name]
				}
				if val == nil {
					rb.Field(i).AppendNull()
					continue
				}
				if err := appendJSONValue(rb.Field(i), e.arrowSchema.Field(i).Type, val); err != nil {
					return nil, fmt.Errorf("encode json field %q (uid=%s): %w", name, ev.UID, err)
				}
			}
		}
	}

	if unsettled {
		settleRows(len(events))
	}
	rec := rb.NewRecordBatch()
	e.builder = rb
	return rec, nil
}

func isMetadataCol(name string) bool {
	switch name {
	case kschema.ColCluster, kschema.ColUID, kschema.ColRV, kschema.ColOp, kschema.ColSynthetic, kschema.ColTS:
		return true
	default:
		return false
	}
}

// appendJSONValue appends v to b, which must be a builder for dt. The type is passed
// along because the Type method of nested builders constructs it anew every time.
func appendJSONValue(b array.Builder, dt arrow.DataType, v any) error {
	if v == nil {
		b.AppendNull()
		return nil
	}

	switch builder := b.(type) {
	case *array.StringBuilder:
		switch val := v.(type) {
		case string:
			builder.Append(val)
		case json.Number:
			builder.Append(val.String())
		case float64:
			// Handles x-kubernetes-int-or-string integer values.
			if val == float64(int64(val)) {
				builder.Append(strconv.FormatInt(int64(val), 10))
			} else {
				builder.Append(strconv.FormatFloat(val, 'f', -1, 64))
			}
		case bool:
			builder.Append(strconv.FormatBool(val))
		default:
			// Handles RawExtension, empty objects, and cycle-broken subtrees.
			raw, err := json.Marshal(val)
			if err != nil {
				return err
			}
			builder.Append(string(raw))
		}
		return nil

	case *array.BooleanBuilder:
		val, ok := v.(bool)
		if !ok {
			builder.AppendNull()
			return nil
		}
		builder.Append(val)
		return nil

	case *array.Int32Builder:
		// NULL rather than a wrapped around, wrong value.
		if n, ok := toInt64(v); ok && n >= math.MinInt32 && n <= math.MaxInt32 {
			builder.Append(int32(n))
		} else {
			builder.AppendNull()
		}
		return nil

	case *array.Int64Builder:
		if n, ok := toInt64(v); ok {
			builder.Append(n)
		} else {
			builder.AppendNull()
		}
		return nil

	case *array.Float32Builder:
		if f, ok := toFloat64(v); ok {
			builder.Append(float32(f))
		} else {
			builder.AppendNull()
		}
		return nil

	case *array.Float64Builder:
		if f, ok := toFloat64(v); ok {
			builder.Append(f)
		} else {
			builder.AppendNull()
		}
		return nil

	case *array.BinaryBuilder:
		switch val := v.(type) {
		case string:
			decoded, err := base64.StdEncoding.DecodeString(val)
			if err != nil {
				builder.Append([]byte(val))
			} else {
				builder.Append(decoded)
			}
		case []byte:
			builder.Append(val)
		default:
			builder.AppendNull()
		}
		return nil

	case *array.TimestampBuilder:
		s, ok := v.(string)
		if !ok || s == "" {
			builder.AppendNull()
			return nil
		}
		ts, err := parseTimestampMicro(s)
		if err != nil {
			builder.AppendNull()
			return nil
		}
		builder.Append(ts)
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
			if err := appendJSONValue(builder.FieldBuilder(i), field.Type, fv); err != nil {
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
			if err := appendJSONValue(vb, elemType, elem); err != nil {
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
			if err := appendJSONValue(ib, itemType, m[k]); err != nil {
				return fmt.Errorf("map[%s]: %w", k, err)
			}
		}
		return nil

	default:
		return fmt.Errorf("unsupported arrow builder type %T", b)
	}
}

func toInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case float64:
		return int64(n), true
	case int64:
		return n, true
	case int:
		return int64(n), true
	case json.Number:
		if i, err := n.Int64(); err == nil {
			return i, true
		}
		// Integers may also be written like 5.0 or 1e3.
		q, ok := new(big.Rat).SetString(n.String())
		if !ok || !q.IsInt() || !q.Num().IsInt64() {
			return 0, false
		}
		return q.Num().Int64(), true
	default:
		return 0, false
	}
}

func toFloat64(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case int64:
		return float64(n), true
	case int:
		return float64(n), true
	case json.Number:
		f, err := n.Float64()
		return f, err == nil
	default:
		return 0, false
	}
}

func parseTimestampMicro(s string) (arrow.Timestamp, error) {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		t, err = time.Parse(time.RFC3339, s)
		if err != nil {
			return 0, err
		}
	}
	return arrow.Timestamp(t.UTC().UnixMicro()), nil
}
