package encoder

import (
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/randfill"

	kschema "github.com/bored-engineer/icekube/internal/schema"
)

// openAPIFor describes typ the way an API server's OpenAPI v3 document would.
func openAPIFor(t testing.TB, gvk schema.GroupVersionKind, typ reflect.Type) []byte {
	t.Helper()
	components := map[string]any{}
	var generate func(reflect.Type) map[string]any
	generate = func(typ reflect.Type) map[string]any {
		for typ.Kind() == reflect.Pointer {
			typ = typ.Elem()
		}
		switch typ {
		case timeType, microTimeType:
			return map[string]any{"type": "string", "format": "date-time"}
		case quantityType:
			return map[string]any{"type": "string"}
		case intOrStringType:
			return map[string]any{"x-kubernetes-int-or-string": true}
		case rawExtensionType, fieldsV1Type:
			return map[string]any{"type": "object"}
		}
		switch typ.Kind() {
		case reflect.String:
			return map[string]any{"type": "string"}
		case reflect.Bool:
			return map[string]any{"type": "boolean"}
		case reflect.Int32:
			return map[string]any{"type": "integer", "format": "int32"}
		case reflect.Int, reflect.Int64:
			return map[string]any{"type": "integer", "format": "int64"}
		case reflect.Slice:
			if typ.Elem().Kind() == reflect.Uint8 {
				return map[string]any{"type": "string", "format": "byte"}
			}
			return map[string]any{"type": "array", "items": generate(typ.Elem())}
		case reflect.Map:
			return map[string]any{"type": "object", "additionalProperties": generate(typ.Elem())}
		case reflect.Struct:
			name := strings.ReplaceAll(typ.PkgPath(), "/", ".") + "." + typ.Name()
			ref := map[string]any{"$ref": "#/components/schemas/" + name}
			if _, ok := components[name]; ok {
				return ref
			}
			props := map[string]any{}
			components[name] = map[string]any{"type": "object", "properties": props}
			var addFields func(reflect.Type)
			addFields = func(typ reflect.Type) {
				for sf := range typ.Fields() {
					switch name, _, _ := strings.Cut(sf.Tag.Get("json"), ","); name {
					case "":
						addFields(sf.Type) // inline
					case "-":
					default:
						props[name] = generate(sf.Type)
					}
				}
			}
			addFields(typ)
			return ref
		default:
			t.Fatalf("unsupported type %v", typ)
			return nil
		}
	}
	root := strings.TrimPrefix(generate(typ)["$ref"].(string), "#/components/schemas/")
	components[root].(map[string]any)["x-kubernetes-group-version-kind"] = []any{
		map[string]any{"group": gvk.Group, "version": gvk.Version, "kind": gvk.Kind},
	}
	doc, err := json.Marshal(map[string]any{"components": map[string]any{"schemas": components}})
	if err != nil {
		t.Fatal(err)
	}
	return doc
}

// Random objects of every kind decoded from protobuf must give exactly the rows
// that JSON gives, and none of those kinds may need the fallback to JSON.
func TestProtoMatchesJSONForRandomObjects(t *testing.T) {
	for gvk, typ := range DefaultProtoRegistry {
		t.Run(gvk.Kind, func(t *testing.T) {
			iceSchema, err := kschema.TranslateOpenAPIV3Doc(openAPIFor(t, gvk, typ), gvk)
			if err != nil {
				t.Fatal(err)
			}
			if missing := FindMissingProtoFields(iceSchema, DescriptorForGVK(gvk)); len(missing) > 0 {
				t.Errorf("fields missing from the protobuf descriptor: %v", missing)
			}
			var fields []iceberg.NestedField
			for _, f := range iceSchema.Fields() {
				if !isMetadataCol(f.Name) {
					fields = append(fields, f)
				}
			}
			fill := randfill.NewWithSeed(1).NilChance(0.4).NumElements(1, 2).MaxDepth(30).Funcs(
				func(s *string, c randfill.Continue) { *s = []string{"", "v", "a<b"}[c.Intn(3)] },
				func(v *metav1.Time, c randfill.Continue) {
					if c.Bool() {
						*v = metav1.NewTime(time.Unix(1_700_000_000+int64(c.Intn(1_000_000)), 0))
					}
				},
				func(v *metav1.MicroTime, _ randfill.Continue) {
					*v = metav1.NewMicroTime(time.Unix(1_700_000_000, 123_000))
				},
				func(v *resource.Quantity, c randfill.Continue) {
					*v = resource.MustParse([]string{"0", "100m", "2Gi"}[c.Intn(3)])
				},
				func(v *intstr.IntOrString, c randfill.Continue) {
					*v = intstr.FromString("http")
					if c.Bool() {
						*v = intstr.FromInt32(int32(c.Intn(3)))
					}
				},
				func(v *runtime.RawExtension, _ randfill.Continue) { v.Raw = []byte(`{"k":1}`) },
				func(v *metav1.FieldsV1, _ randfill.Continue) { *v = *metav1.NewFieldsV1(`{"f:x":{}}`) },
				// The API server sets these on embedded objects.
				func(v *metav1.TypeMeta, _ randfill.Continue) {
					*v = metav1.TypeMeta{APIVersion: "v1", Kind: "PersistentVolumeClaim"}
				},
			)
			for range 40 {
				obj := reflect.New(typ)
				fill.Fill(obj.Interface())
				obj.Elem().FieldByName("TypeMeta").SetZero() // like list items
				fromProto, fromJSON := encodeBoth(t, gvk, fields, obj.Interface().(interface{ Marshal() ([]byte, error) }))
				for _, f := range fields {
					if diff := firstDifference(f.Name, fromProto[f.Name], fromJSON[f.Name]); diff != "" {
						t.Fatal(diff)
					}
				}
			}
		})
	}
}

// firstDifference returns the path and values at which p and j differ, or "".
func firstDifference(path string, p, j any) string {
	switch pv := parseObject(p).(type) {
	case map[string]any:
		jv, ok := parseObject(j).(map[string]any)
		if !ok {
			break
		}
		keys := maps.Clone(pv)
		maps.Copy(keys, jv)
		for _, k := range slices.Sorted(maps.Keys(keys)) {
			pe, inProto := pv[k]
			je, inJSON := jv[k]
			if inProto != inJSON {
				return fmt.Sprintf("%s.%s: in proto: %t (%v), in json: %t (%v)", path, k, inProto, pe, inJSON, je)
			}
			if diff := firstDifference(path+"."+k, pe, je); diff != "" {
				return diff
			}
		}
		return ""
	case []any:
		jv, ok := j.([]any)
		if !ok || len(pv) != len(jv) {
			break
		}
		for i := range pv {
			if diff := firstDifference(fmt.Sprintf("%s[%d]", path, i), pv[i], jv[i]); diff != "" {
				return diff
			}
		}
		return ""
	}
	if !reflect.DeepEqual(p, j) {
		return fmt.Sprintf("%s: proto=%#v json=%#v", path, p, j)
	}
	return ""
}

// parseObject parses strings holding JSON objects, whose key order may differ.
func parseObject(v any) any {
	if s, ok := v.(string); ok {
		var m map[string]any
		if json.Unmarshal([]byte(s), &m) == nil {
			return m
		}
	}
	return v
}
