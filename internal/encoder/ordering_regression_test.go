package encoder

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/bored-engineer/icekube/internal/batch"
	ks "github.com/bored-engineer/icekube/internal/schema"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func TestExactDecimalInteger(t *testing.T) {
	if n, ok := toInt64(json.Number("9007199254740993.0")); !ok || n != 9007199254740993 {
		t.Fatalf("9007199254740993.0 became %d valid=%v", n, ok)
	}
}

func TestPreserveUnknownFieldsWithDeclaredProperties(t *testing.T) {
	gvk := schema.GroupVersionKind{Group: "example.org", Version: "v1", Kind: "Foo"}
	sc, err := ks.TranslateOpenAPIV3Doc([]byte(`{"components":{"schemas":{"Foo":{"x-kubernetes-preserve-unknown-fields":true,"x-kubernetes-group-version-kind":[{"group":"example.org","version":"v1","kind":"Foo"}],"properties":{"spec":{"type":"object","x-kubernetes-preserve-unknown-fields":true,"properties":{"known":{"type":"string"}}}}}}}}`), gvk)
	if err != nil {
		t.Fatal(err)
	}
	enc, err := NewBatchEncoder(sc, nil)
	if err != nil {
		t.Fatal(err)
	}
	rec, err := enc.Encode("a", time.Now(), []batch.Event{{UID: "a", ResourceVersion: "1", Op: "ADDED", Raw: []byte(`{"extra":true,"spec":{"known":"kept","custom":"retained"}}`)}})
	if err != nil {
		t.Fatal(err)
	}
	defer rec.Release()
	value := func(name string) string {
		return rec.Column(rec.Schema().FieldIndices(name)[0]).(*array.String).Value(0)
	}
	if got := value("spec"); got != `{"custom":"retained","known":"kept"}` {
		t.Fatalf("spec = %s", got)
	}
	if got := value(ks.ColRaw); got != `{"extra":true,"spec":{"known":"kept","custom":"retained"}}` {
		t.Fatalf("raw = %s", got)
	}
}

func TestNumericTokenAfterOpaqueRestart(t *testing.T) {
	sc, err := ks.TranslateOpenAPIV3Doc([]byte(podTestOpenAPI), schema.GroupVersionKind{Version: "v1", Kind: "Pod"})
	if err != nil {
		t.Fatal(err)
	}
	enc, err := NewBatchEncoder(sc, nil)
	if err != nil {
		t.Fatal(err)
	}
	enc.ResumeOpaqueClock(100)
	rec, err := enc.Encode("c", time.UnixMicro(90), []batch.Event{{UID: "p", ResourceVersion: "32", Op: batch.OpAdded}})
	if err != nil {
		t.Fatal(err)
	}
	defer rec.Release()
	if rv := rec.Column(rec.Schema().FieldIndices(ks.ColRV)[0]).(*array.Int64).Value(0); rv != 0 || enc.OpaqueClock() != 101 {
		t.Fatalf("rv=%d clock=%d", rv, enc.OpaqueClock())
	}
}
