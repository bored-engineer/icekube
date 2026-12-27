package k8s

import (
	"bytes"
	"net/http"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer/protobuf"
)

func TestHTTPErrorProtobufStatus(t *testing.T) {
	status := &metav1.Status{Message: "pods is forbidden"}
	status.SetGroupVersionKind(schema.GroupVersionKind{Version: "v1", Kind: "Status"})
	var body bytes.Buffer
	if err := protobuf.NewSerializer(nil, nil).Encode(status, &body); err != nil {
		t.Fatal(err)
	}
	for name, raw := range map[string]string{"protobuf": body.String(), "text": "pods is forbidden"} {
		err := &HTTPError{Operation: "list", Resource: "pods", StatusCode: http.StatusForbidden, Body: raw}
		if got, want := err.Error(), "list pods: HTTP 403: pods is forbidden"; got != want {
			t.Errorf("%s: Error() = %q, want %q", name, got, want)
		}
	}
}
