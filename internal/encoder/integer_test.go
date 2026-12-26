package encoder

import (
	"encoding/json"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

func TestJSONIntegers(t *testing.T) {
	for in, want := range map[string][2]string{ // int32, int64
		"5": {"5", "5"}, "-5.0": {"-5", "-5"}, "1e3": {"1000", "1000"}, "5.5": {"(null)", "(null)"},
		"3000000000": {"(null)", "3000000000"}, "9223372036854775807": {"(null)", "9223372036854775807"},
		"1e30": {"(null)", "(null)"},
	} {
		b32, b64 := array.NewInt32Builder(memory.DefaultAllocator), array.NewInt64Builder(memory.DefaultAllocator)
		if err := appendJSONValue(b32, arrow.PrimitiveTypes.Int32, json.Number(in)); err != nil {
			t.Fatal(err)
		}
		if err := appendJSONValue(b64, arrow.PrimitiveTypes.Int64, json.Number(in)); err != nil {
			t.Fatal(err)
		}
		if got := [2]string{b32.NewArray().ValueStr(0), b64.NewArray().ValueStr(0)}; got != want {
			t.Errorf("%s: got %v, want %v", in, got, want)
		}
	}
}
