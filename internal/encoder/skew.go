package encoder

import (
	"slices"

	"github.com/apache/iceberg-go"
)

// FindMissingProtoFields compares an Iceberg schema (derived from a cluster's
// OpenAPI v3 schema) against a compiled ProtoDescriptor and returns dotted paths
// of any Kubernetes fields present in the schema but missing from the protobuf
// descriptor. If non-empty, the caller should fall back to JSON wire format for
// that (cluster, GVK) stream so newer cluster fields are not silently dropped.
func FindMissingProtoFields(iceSchema *iceberg.Schema, desc *ProtoDescriptor) []string {
	if iceSchema == nil || desc == nil {
		return nil
	}
	var missing []string
	for _, f := range iceSchema.Fields() {
		if isMetadataCol(f.Name) {
			continue
		}
		checkField(f.Name, f.Type, desc, &missing)
	}
	slices.Sort(missing)
	return missing
}

func checkField(path string, iceType iceberg.Type, desc *ProtoDescriptor, missing *[]string) {
	if desc == nil {
		return
	}
	// Extract the leaf segment of path for lookup in current desc.
	leaf := path
	for i := len(path) - 1; i >= 0; i-- {
		if path[i] == '.' {
			leaf = path[i+1:]
			break
		}
	}
	if _, ok := desc.TypeMeta[leaf]; ok {
		return // Not part of the message, but filled in when decoding it.
	}
	pf := findProtoField(desc, leaf)
	if pf == nil {
		*missing = append(*missing, path)
		return
	}

	switch t := iceType.(type) {
	case *iceberg.StructType:
		if pf.Sub == nil {
			return
		}
		for _, child := range t.FieldList {
			checkField(path+"."+child.Name, child.Type, pf.Sub, missing)
		}
	case *iceberg.ListType:
		if elemStruct, ok := t.Element.(*iceberg.StructType); ok && pf.Sub != nil {
			for _, child := range elemStruct.FieldList {
				checkField(path+"[]."+child.Name, child.Type, pf.Sub, missing)
			}
		}
	case *iceberg.MapType:
		if valStruct, ok := t.ValueType.(*iceberg.StructType); ok && pf.Sub != nil {
			for _, child := range valStruct.FieldList {
				checkField(path+"{}."+child.Name, child.Type, pf.Sub, missing)
			}
		}
	}
}

func findProtoField(desc *ProtoDescriptor, leaf string) *ProtoField {
	if desc == nil {
		return nil
	}
	for _, candidate := range desc.Fields {
		if !candidate.Inline && candidate.JSONName == leaf {
			return candidate
		}
	}
	for _, candidate := range desc.Fields {
		if candidate.Inline && candidate.Sub != nil {
			if found := findProtoField(candidate.Sub, leaf); found != nil {
				return found
			}
		}
	}
	return nil
}
