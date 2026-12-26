package schema

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/rest"
)

const samplePodOpenAPI = `{
  "components": {
    "schemas": {
      "io.k8s.apimachinery.pkg.apis.meta.v1.Time": {
        "type": "string",
        "format": "date-time"
      },
      "io.k8s.apimachinery.pkg.api.resource.Quantity": {
        "type": "string"
      },
      "io.k8s.apimachinery.pkg.util.intstr.IntOrString": {
        "x-kubernetes-int-or-string": true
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
      "io.k8s.api.core.v1.RecursiveNode": {
        "type": "object",
        "properties": {
          "label": { "type": "string" },
          "child": { "$ref": "#/components/schemas/io.k8s.api.core.v1.RecursiveNode" }
        }
      },
      "io.k8s.api.core.v1.Pod": {
        "type": "object",
        "x-kubernetes-group-version-kind": [
          { "group": "", "version": "v1", "kind": "Pod" }
        ],
        "properties": {
          "apiVersion": { "type": "string" },
          "kind": { "type": "string" },
          "metadata": { "$ref": "#/components/schemas/io.k8s.apimachinery.pkg.apis.meta.v1.ObjectMeta" },
          "spec": {
            "type": "object",
            "properties": {
              "nodeName": { "type": "string" },
              "targetPort": { "$ref": "#/components/schemas/io.k8s.apimachinery.pkg.util.intstr.IntOrString" },
              "cpuLimit": { "$ref": "#/components/schemas/io.k8s.apimachinery.pkg.api.resource.Quantity" },
              "emptyMarker": { "type": "object" },
              "recursive": { "$ref": "#/components/schemas/io.k8s.api.core.v1.RecursiveNode" }
            }
          }
        }
      }
    }
  }
}`

func TestTranslateOpenAPIV3Doc(t *testing.T) {
	iceSchema, err := TranslateOpenAPIV3Doc([]byte(samplePodOpenAPI), schema.GroupVersionKind{
		Group: "", Version: "v1", Kind: "Pod",
	})
	if err != nil {
		t.Fatalf("TranslateOpenAPIV3Doc failed: %v", err)
	}

	// Verify the 6 injected metadata columns are required with fixed IDs.
	for i, name := range MetadataColumnNames {
		f, ok := iceSchema.FindFieldByName(name)
		if !ok {
			t.Fatalf("missing injected metadata column %q", name)
		}
		if f.ID != i+1 || !f.Required {
			t.Fatalf("column %q: got id=%d required=%v, want id=%d required=true", name, f.ID, f.Required, i+1)
		}
	}

	// Verify metadata.labels is map<string, string> and metadata.creationTimestamp is timestamptz.
	metaField, ok := iceSchema.FindFieldByName("metadata")
	if !ok {
		t.Fatalf("missing metadata field")
	}
	if metaField.Required {
		t.Fatalf("expected K8s payload field metadata to be optional")
	}
	metaStruct, ok := metaField.Type.(*iceberg.StructType)
	if !ok {
		t.Fatalf("expected metadata to be StructType, got %T", metaField.Type)
	}

	var foundLabels, foundTS bool
	for _, f := range metaStruct.FieldList {
		switch f.Name {
		case "labels":
			if _, ok := f.Type.(*iceberg.MapType); !ok {
				t.Fatalf("expected metadata.labels to be MapType, got %T", f.Type)
			}
			foundLabels = true
		case "creationTimestamp":
			if f.Type != iceberg.PrimitiveTypes.TimestampTz {
				t.Fatalf("expected metadata.creationTimestamp to be TimestampTz, got %v", f.Type)
			}
			foundTS = true
		}
	}
	if !foundLabels || !foundTS {
		t.Fatalf("missing expected metadata fields (labels=%v, creationTimestamp=%v)", foundLabels, foundTS)
	}

	// Verify edge cases under spec: emptyMarker -> string, targetPort -> string, cpuLimit -> string, recursive cycle -> string.
	specField, ok := iceSchema.FindFieldByName("spec")
	if !ok {
		t.Fatalf("missing spec field")
	}
	specStruct := specField.Type.(*iceberg.StructType)
	for _, f := range specStruct.FieldList {
		switch f.Name {
		case "emptyMarker", "targetPort", "cpuLimit":
			if f.Type != iceberg.PrimitiveTypes.String {
				t.Fatalf("expected spec.%s to map to string, got %v", f.Name, f.Type)
			}
		case "recursive":
			recStruct, ok := f.Type.(*iceberg.StructType)
			if !ok {
				t.Fatalf("expected spec.recursive to be StructType, got %T", f.Type)
			}
			for _, rf := range recStruct.FieldList {
				if rf.Name == "child" && rf.Type != iceberg.PrimitiveTypes.String {
					t.Fatalf("expected recursive cycle child to fall back to string, got %v", rf.Type)
				}
			}
		}
	}
}

func TestOpenAPICancellation(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/openapi/v3" {
			_, _ = w.Write([]byte(`{"paths":{"api/v1":{"serverRelativeURL":"/openapi/v3/api/v1"}}}`))
			return
		}
		<-r.Context().Done()
	}))
	defer srv.Close()
	client, err := discovery.NewDiscoveryClientForConfig(&rest.Config{Host: srv.URL, Timeout: 3 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = FetchGVKSchema(ctx, client, schema.GroupVersionKind{Version: "v1", Kind: "Pod"})
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > time.Second {
		t.Fatalf("cancellation after %v: %v", time.Since(start), err)
	}
}

func TestCustomCRDRefNamedTimeIsNotCoerced(t *testing.T) {
	const doc = `{
	  "components": {
	    "schemas": {
	      "com.example.v1.Time": {
	        "type": "object",
	        "properties": {
	          "hour": { "type": "integer", "format": "int32" },
	          "minute": { "type": "integer", "format": "int32" }
	        }
	      },
	      "com.example.v1.Schedule": {
	        "type": "object",
	        "x-kubernetes-group-version-kind": [
	          { "group": "example.com", "version": "v1", "kind": "Schedule" }
	        ],
	        "properties": {
	          "at": { "$ref": "#/components/schemas/com.example.v1.Time" }
	        }
	      }
	    }
	  }
	}`
	iceSchema, err := TranslateOpenAPIV3Doc([]byte(doc), schema.GroupVersionKind{
		Group: "example.com", Version: "v1", Kind: "Schedule",
	})
	if err != nil {
		t.Fatalf("TranslateOpenAPIV3Doc: %v", err)
	}
	f, ok := iceSchema.FindFieldByName("at")
	if !ok {
		t.Fatalf("missing field 'at'")
	}
	if _, ok := f.Type.(*iceberg.StructType); !ok {
		t.Fatalf("expected custom com.example.v1.Time to translate as StructType, got %T", f.Type)
	}
}
