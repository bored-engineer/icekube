package encoder

import (
	"slices"
	"testing"

	"k8s.io/apimachinery/pkg/runtime/schema"

	kschema "github.com/bored-engineer/icekube/internal/schema"
)

const skewedPodOpenAPI = `{
  "components": {
    "schemas": {
      "io.k8s.apimachinery.pkg.apis.meta.v1.ObjectMeta": {
        "type": "object",
        "properties": {
          "name": { "type": "string" },
          "uid": { "type": "string" }
        }
      },
      "io.k8s.api.core.v1.Pod": {
        "type": "object",
        "x-kubernetes-group-version-kind": [
          { "group": "", "version": "v1", "kind": "Pod" }
        ],
        "properties": {
          "metadata": { "$ref": "#/components/schemas/io.k8s.apimachinery.pkg.apis.meta.v1.ObjectMeta" },
          "spec": {
            "type": "object",
            "properties": {
              "nodeName": { "type": "string" },
              "futureK8s135Field": { "type": "string" }
            }
          }
        }
      }
    }
  }
}`

func TestFindMissingProtoFields(t *testing.T) {
	gvk := schema.GroupVersionKind{Group: "", Version: "v1", Kind: "Pod"}
	desc := DescriptorForGVK(gvk)

	// Matching schema: zero missing fields.
	okSchema, err := kschema.TranslateOpenAPIV3Doc([]byte(podTestOpenAPI), gvk)
	if err != nil {
		t.Fatalf("TranslateOpenAPIV3Doc: %v", err)
	}
	if missing := FindMissingProtoFields(okSchema, desc); len(missing) != 0 {
		t.Fatalf("expected 0 missing fields for known Pod schema, got %v", missing)
	}

	// Skewed schema: detects spec.futureK8s135Field.
	skewedSchema, err := kschema.TranslateOpenAPIV3Doc([]byte(skewedPodOpenAPI), gvk)
	if err != nil {
		t.Fatalf("TranslateOpenAPIV3Doc(skewed): %v", err)
	}
	missing := FindMissingProtoFields(skewedSchema, desc)
	if !slices.Equal(missing, []string{"spec.futureK8s135Field"}) {
		t.Fatalf("got missing=%v, want [spec.futureK8s135Field]", missing)
	}
}
