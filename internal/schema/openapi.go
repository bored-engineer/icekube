package schema

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"sync"

	"github.com/apache/iceberg-go"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/openapi"
)

const (
	// MaxNestingDepth bounds recursive OpenAPI v3 schema translation before
	// falling back to a raw JSON string column.
	MaxNestingDepth = 16

	// Injected icekube metadata column names. The "_icekube_" prefix is
	// Avro/Iceberg/SQL safe without quoting and avoids colliding with upstream
	// Kubernetes fields or engine/Iceberg system columns.
	ColCluster   = "_icekube_cluster"
	ColUID       = "_icekube_uid"
	ColRV        = "_icekube_rv"
	ColOp        = "_icekube_op"
	ColSynthetic = "_icekube_synthetic"
	ColTS        = "_icekube_ts"
	ColRaw       = "_icekube_raw"

	// Reserved field IDs for injected icekube metadata columns.
	FieldIDCluster   = 1
	FieldIDUID       = 2
	FieldIDRV        = 3
	FieldIDOp        = 4
	FieldIDSynthetic = 5
	FieldIDTS        = 6
)

// MetadataColumnNames lists the injected top-level columns in fixed order.
var MetadataColumnNames = []string{
	ColCluster,
	ColUID,
	ColRV,
	ColOp,
	ColSynthetic,
	ColTS,
}

// OpenAPIDoc is a minimal representation of a Kubernetes OpenAPI v3 group document.
type OpenAPIDoc struct {
	Components struct {
		Schemas map[string]map[string]any `json:"schemas"`
	} `json:"components"`
}

const (
	maxCachedDocs    = 256
	maxCachedSchemas = 1024
)

type schemaCacheKey struct {
	hash string
	gvk  schema.GroupVersionKind
}

type docFlight struct {
	done chan struct{}
	doc  *OpenAPIDoc
	err  error
}

type pathsFlight struct {
	done  chan struct{}
	paths map[string]openapi.GroupVersionWithContext
	err   error
}

var (
	openAPICacheMu   sync.Mutex
	openAPIDocCache  = make(map[string]*OpenAPIDoc)
	openAPIDocFlight = make(map[string]*docFlight)
	openAPISchemaMap = make(map[schemaCacheKey]*iceberg.Schema)
	pathsFlightMu    sync.Mutex
	pathsFlights     = make(map[discovery.DiscoveryInterface]*pathsFlight)
)

func fetchOpenAPIPaths(ctx context.Context, disc discovery.DiscoveryInterface) (map[string]openapi.GroupVersionWithContext, error) {
	pathsFlightMu.Lock()
	if fl, ok := pathsFlights[disc]; ok {
		pathsFlightMu.Unlock()
		select {
		case <-fl.done:
			return fl.paths, fl.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	fl := &pathsFlight{done: make(chan struct{})}
	pathsFlights[disc] = fl
	pathsFlightMu.Unlock()

	paths, err := openapi.ToClientWithContext(disc.OpenAPIV3()).PathsWithContext(ctx)

	pathsFlightMu.Lock()
	delete(pathsFlights, disc)
	fl.paths, fl.err = paths, err
	close(fl.done)
	pathsFlightMu.Unlock()
	return paths, err
}

// openAPIHash extracts the immutable content hash from a Kubernetes OpenAPI v3
// ServerRelativeURL (e.g. "/openapi/v3/api/v1?hash=<128-hex-sha512>"). Returns ""
// if the URL carries no cryptographic hash (e.g. minimal mock servers), disabling caching.
func openAPIHash(serverRelativeURL string) string {
	idx := strings.IndexByte(serverRelativeURL, '?')
	if idx < 0 {
		return ""
	}
	q, err := url.ParseQuery(serverRelativeURL[idx+1:])
	if err != nil {
		return ""
	}
	h := q.Get("hash")
	if len(h) < 32 {
		return ""
	}
	return h
}

func fetchOrLoadOpenAPIDoc(ctx context.Context, gv openapi.GroupVersionWithContext, hash, groupPath string) (*OpenAPIDoc, error) {
	if hash == "" {
		raw, err := gv.SchemaWithContext(ctx, "application/json")
		if err != nil {
			return nil, fmt.Errorf("fetch openapi v3 schema for %s: %w", groupPath, err)
		}
		var doc OpenAPIDoc
		if err := json.Unmarshal(raw, &doc); err != nil {
			return nil, fmt.Errorf("unmarshal openapi v3 doc: %w", err)
		}
		return &doc, nil
	}

	openAPICacheMu.Lock()
	if doc, ok := openAPIDocCache[hash]; ok {
		openAPICacheMu.Unlock()
		return doc, nil
	}
	if fl, ok := openAPIDocFlight[hash]; ok {
		openAPICacheMu.Unlock()
		select {
		case <-fl.done:
			return fl.doc, fl.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	fl := &docFlight{done: make(chan struct{})}
	openAPIDocFlight[hash] = fl
	openAPICacheMu.Unlock()

	raw, err := gv.SchemaWithContext(ctx, "application/json")
	var doc *OpenAPIDoc
	if err != nil {
		err = fmt.Errorf("fetch openapi v3 schema for %s: %w", groupPath, err)
	} else {
		var parsed OpenAPIDoc
		if uErr := json.Unmarshal(raw, &parsed); uErr != nil {
			err = fmt.Errorf("unmarshal openapi v3 doc: %w", uErr)
		} else {
			doc = &parsed
		}
	}

	openAPICacheMu.Lock()
	delete(openAPIDocFlight, hash)
	if err == nil {
		if len(openAPIDocCache) >= maxCachedDocs {
			clear(openAPIDocCache)
		}
		openAPIDocCache[hash] = doc
	}
	fl.doc, fl.err = doc, err
	close(fl.done)
	openAPICacheMu.Unlock()
	return doc, err
}

// FetchGVKSchema fetches the OpenAPI v3 schema for gvk from a Kubernetes cluster
// via discoveryClient and translates it into an Apache Iceberg schema with
// injected icekube metadata columns.
func FetchGVKSchema(ctx context.Context, disc discovery.DiscoveryInterface, gvk schema.GroupVersionKind) (*iceberg.Schema, error) {
	paths, err := fetchOpenAPIPaths(ctx, disc)
	if err != nil {
		return nil, fmt.Errorf("list openapi v3 paths: %w", err)
	}

	groupPath := openAPIGroupPath(gvk.Group, gvk.Version)
	gv, ok := paths[groupPath]
	if !ok {
		return nil, fmt.Errorf("openapi v3 path %q not found on cluster", groupPath)
	}

	hash := openAPIHash(gv.ServerRelativeURL())
	if hash != "" {
		key := schemaCacheKey{hash: hash, gvk: gvk}
		openAPICacheMu.Lock()
		if cached, ok := openAPISchemaMap[key]; ok {
			openAPICacheMu.Unlock()
			return cached, nil
		}
		openAPICacheMu.Unlock()
	}

	doc, err := fetchOrLoadOpenAPIDoc(ctx, gv, hash, groupPath)
	if err != nil {
		return nil, err
	}

	iceSchema, err := translateOpenAPIDoc(doc, gvk)
	if err != nil {
		return nil, err
	}

	if hash != "" {
		key := schemaCacheKey{hash: hash, gvk: gvk}
		openAPICacheMu.Lock()
		if len(openAPISchemaMap) >= maxCachedSchemas {
			clear(openAPISchemaMap)
		}
		openAPISchemaMap[key] = iceSchema
		openAPICacheMu.Unlock()
	}
	return iceSchema, nil
}

// Revision returns an opaque value that changes when the OpenAPI v3 document
// containing gvk changes. It only fetches the (small) index, whose URLs embed a
// content hash.
func Revision(ctx context.Context, disc discovery.DiscoveryInterface, gvk schema.GroupVersionKind) (string, error) {
	paths, err := fetchOpenAPIPaths(ctx, disc)
	if err != nil {
		return "", fmt.Errorf("list openapi v3 paths: %w", err)
	}
	gv, ok := paths[openAPIGroupPath(gvk.Group, gvk.Version)]
	if !ok {
		return "", nil
	}
	return gv.ServerRelativeURL(), nil
}

func openAPIGroupPath(group, version string) string {
	if group == "" {
		return "api/" + version
	}
	return "apis/" + group + "/" + version
}

// TranslateOpenAPIV3Doc parses a raw OpenAPI v3 JSON document, finds the root
// schema matching gvk via x-kubernetes-group-version-kind, and converts it to
// an Iceberg schema with injected metadata columns.
func TranslateOpenAPIV3Doc(rawDoc []byte, gvk schema.GroupVersionKind) (*iceberg.Schema, error) {
	var doc OpenAPIDoc
	if err := json.Unmarshal(rawDoc, &doc); err != nil {
		return nil, fmt.Errorf("unmarshal openapi v3 doc: %w", err)
	}
	return translateOpenAPIDoc(&doc, gvk)
}

func translateOpenAPIDoc(doc *OpenAPIDoc, gvk schema.GroupVersionKind) (*iceberg.Schema, error) {

	rootKey, rootSchema, err := findGVKSchema(doc.Components.Schemas, gvk)
	if err != nil {
		return nil, err
	}

	t := &translator{
		components: doc.Components.Schemas,
		nextID:     FieldIDTS + 1,
	}

	fields := []iceberg.NestedField{
		{ID: FieldIDCluster, Name: ColCluster, Type: iceberg.PrimitiveTypes.String, Required: true},
		{ID: FieldIDUID, Name: ColUID, Type: iceberg.PrimitiveTypes.String, Required: true},
		{ID: FieldIDRV, Name: ColRV, Type: iceberg.PrimitiveTypes.Int64, Required: true},
		{ID: FieldIDOp, Name: ColOp, Type: iceberg.PrimitiveTypes.String, Required: true},
		{ID: FieldIDSynthetic, Name: ColSynthetic, Type: iceberg.PrimitiveTypes.Bool, Required: true},
		{ID: FieldIDTS, Name: ColTS, Type: iceberg.PrimitiveTypes.TimestampTz, Required: true},
	}

	// Keep typed columns for declared root properties alongside the full
	// object when the CRD allows arbitrary top-level keys.
	if preserve, _ := rootSchema["x-kubernetes-preserve-unknown-fields"].(bool); preserve {
		fields = append(fields, iceberg.NestedField{ID: t.allocID(), Name: ColRaw, Type: iceberg.PrimitiveTypes.String})
	}
	props, _ := rootSchema["properties"].(map[string]any)
	propNames := sortedKeys(props)
	visited := map[string]bool{rootKey: true}

	for _, name := range propNames {
		// Avoid colliding with injected metadata columns.
		if name == ColRaw || slices.Contains(MetadataColumnNames, name) {
			continue
		}
		propSchema, _ := props[name].(map[string]any)
		iceType := t.translateType(propSchema, visited, 1)
		fields = append(fields, iceberg.NestedField{
			ID:       t.allocID(),
			Name:     name,
			Type:     iceType,
			Required: false,
		})
	}

	return iceberg.NewSchema(0, fields...), nil
}

func findGVKSchema(schemas map[string]map[string]any, gvk schema.GroupVersionKind) (string, map[string]any, error) {
	// Sort keys for deterministic selection if multiple aliases exist.
	for _, key := range sortedKeysAny(schemas) {
		s := schemas[key]
		gvks, ok := s["x-kubernetes-group-version-kind"].([]any)
		if !ok {
			continue
		}
		for _, item := range gvks {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			g, _ := m["group"].(string)
			v, _ := m["version"].(string)
			k, _ := m["kind"].(string)
			if g == gvk.Group && v == gvk.Version && k == gvk.Kind {
				return key, s, nil
			}
		}
	}
	return "", nil, fmt.Errorf("openapi v3 schema not found for GVK %s", gvk.String())
}

type translator struct {
	components map[string]map[string]any
	nextID     int
}

func (t *translator) allocID() int {
	id := t.nextID
	t.nextID++
	return id
}

func (t *translator) translateType(s map[string]any, visited map[string]bool, depth int) iceberg.Type {
	if s == nil || depth > MaxNestingDepth {
		return iceberg.PrimitiveTypes.String
	}

	// Follow $ref (including OpenAPI v3 allOf: [{$ref: ...}] wrapper used by K8s).
	if ref := extractRef(s); ref != "" {
		refName := strings.TrimPrefix(ref, "#/components/schemas/")
		if isKnownStringScalarRef(refName) {
			return iceberg.PrimitiveTypes.String
		}
		if isKnownTimestampRef(refName) {
			return iceberg.PrimitiveTypes.TimestampTz
		}
		if isKnownRawJSONRef(refName) {
			return iceberg.PrimitiveTypes.String
		}
		if visited[refName] {
			// Cycle detected: fall back to raw JSON string.
			return iceberg.PrimitiveTypes.String
		}
		target, ok := t.components[refName]
		if !ok {
			return iceberg.PrimitiveTypes.String
		}
		nextVisited := copyMap(visited)
		nextVisited[refName] = true
		return t.translateType(target, nextVisited, depth+1)
	}

	// Special Kubernetes extensions.
	if b, _ := s["x-kubernetes-int-or-string"].(bool); b {
		return iceberg.PrimitiveTypes.String
	}
	if b, _ := s["x-kubernetes-preserve-unknown-fields"].(bool); b {
		// A struct would discard siblings of declared properties.
		return iceberg.PrimitiveTypes.String
	}

	typ, _ := s["type"].(string)
	format, _ := s["format"].(string)

	switch typ {
	case "string":
		switch format {
		case "date-time":
			return iceberg.PrimitiveTypes.TimestampTz
		case "byte":
			return iceberg.PrimitiveTypes.Binary
		default:
			return iceberg.PrimitiveTypes.String
		}
	case "boolean":
		return iceberg.PrimitiveTypes.Bool
	case "integer":
		if format == "int32" {
			return iceberg.PrimitiveTypes.Int32
		}
		return iceberg.PrimitiveTypes.Int64
	case "number":
		if format == "float" {
			return iceberg.PrimitiveTypes.Float32
		}
		return iceberg.PrimitiveTypes.Float64
	case "array":
		items, _ := s["items"].(map[string]any)
		elemID := t.allocID()
		elemType := t.translateType(items, visited, depth+1)
		return &iceberg.ListType{
			ElementID:       elemID,
			Element:         elemType,
			ElementRequired: false,
		}
	case "object", "":
		// Check for map (additionalProperties).
		if addl, ok := s["additionalProperties"].(map[string]any); ok {
			keyID := t.allocID()
			valID := t.allocID()
			valType := t.translateType(addl, visited, depth+1)
			return &iceberg.MapType{
				KeyID:         keyID,
				KeyType:       iceberg.PrimitiveTypes.String,
				ValueID:       valID,
				ValueType:     valType,
				ValueRequired: false,
			}
		}
		// Check for struct (properties).
		props, _ := s["properties"].(map[string]any)
		if len(props) == 0 {
			// Iceberg forbids empty struct<>; store as raw JSON string.
			return iceberg.PrimitiveTypes.String
		}
		propNames := sortedKeys(props)
		structFields := make([]iceberg.NestedField, 0, len(propNames))
		for _, name := range propNames {
			propSchema, _ := props[name].(map[string]any)
			fid := t.allocID()
			ft := t.translateType(propSchema, visited, depth+1)
			structFields = append(structFields, iceberg.NestedField{
				ID:       fid,
				Name:     name,
				Type:     ft,
				Required: false,
			})
		}
		return &iceberg.StructType{FieldList: structFields}
	default:
		return iceberg.PrimitiveTypes.String
	}
}

func extractRef(s map[string]any) string {
	if ref, ok := s["$ref"].(string); ok && ref != "" {
		return ref
	}
	if allOf, ok := s["allOf"].([]any); ok && len(allOf) == 1 {
		if m, ok := allOf[0].(map[string]any); ok {
			if ref, ok := m["$ref"].(string); ok && ref != "" {
				return ref
			}
		}
	}
	return ""
}

func isKnownStringScalarRef(refName string) bool {
	if !strings.HasPrefix(refName, "io.k8s.") {
		return false
	}
	return strings.HasSuffix(refName, ".Quantity") ||
		strings.HasSuffix(refName, ".IntOrString") ||
		strings.HasSuffix(refName, ".Duration")
}

func isKnownTimestampRef(refName string) bool {
	if !strings.HasPrefix(refName, "io.k8s.") {
		return false
	}
	return strings.HasSuffix(refName, ".Time") ||
		strings.HasSuffix(refName, ".MicroTime")
}

func isKnownRawJSONRef(refName string) bool {
	if !strings.HasPrefix(refName, "io.k8s.") {
		return false
	}
	return strings.HasSuffix(refName, ".RawExtension") ||
		strings.HasSuffix(refName, ".JSON") ||
		strings.HasSuffix(refName, ".FieldsV1")
}

func sortedKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

func sortedKeysAny(m map[string]map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

func copyMap(m map[string]bool) map[string]bool {
	out := make(map[string]bool, len(m)+1)
	for k, v := range m {
		out[k] = v
	}
	return out
}
