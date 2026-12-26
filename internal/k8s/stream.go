package k8s

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"

	"github.com/bored-engineer/icekube/internal/batch"
	"github.com/bored-engineer/icekube/internal/encoder"
	"github.com/bored-engineer/icekube/internal/metrics"
)

const (
	acceptProtobufFirst = "application/vnd.kubernetes.protobuf, application/json;q=0.9"
	acceptJSONOnly      = "application/json"
	defaultListPageSize = 500
	maxListPageRetries  = 3
)

// ErrGone is returned by WatchFrom when the Kubernetes API server responds with
// 410 Gone (the requested resourceVersion has been compacted from etcd).
var ErrGone = errors.New("kubernetes watch resourceVersion expired (410 Gone)")

// HTTPError represents a non-200 HTTP response from a Kubernetes API server.
type HTTPError struct {
	Operation  string
	Resource   string
	StatusCode int
	Body       string
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("%s %s: HTTP %d: %s", e.Operation, e.Resource, e.StatusCode, e.Body)
}

// StreamClient performs stateless, Protobuf-first List and Watch calls directly
// against a Kubernetes API server without maintaining an Informer cache.
type StreamClient struct {
	baseURL         string
	httpClient      *http.Client
	preferJSON      bool
	listPageTimeout time.Duration
	watchTimeout    time.Duration
}

// NewStreamClient constructs a StreamClient from a Kubernetes rest.Config.
func NewStreamClient(cfg *rest.Config, preferJSON bool) (*StreamClient, error) {
	hc, err := rest.HTTPClientFor(cfg)
	if err != nil {
		return nil, fmt.Errorf("build http client: %w", err)
	}
	return &StreamClient{
		baseURL:         strings.TrimRight(cfg.Host, "/"),
		httpClient:      hc,
		preferJSON:      preferJSON,
		listPageTimeout: 30 * time.Second,
		watchTimeout:    5 * time.Minute,
	}, nil
}

// SetTimeouts configures per-page List timeout and server-side Watch timeoutSeconds.
func (c *StreamClient) SetTimeouts(listPageTimeout, watchTimeout time.Duration) {
	if listPageTimeout > 0 {
		c.listPageTimeout = listPageTimeout
	}
	if watchTimeout > 0 {
		c.watchTimeout = watchTimeout
	}
}

func (c *StreamClient) acceptHeader() string {
	if c.preferJSON {
		return acceptJSONOnly
	}
	return acceptProtobufFirst
}

func resourceURLPath(gvr schema.GroupVersionResource) string {
	if gvr.Group == "" {
		return fmt.Sprintf("/api/%s/%s", gvr.Version, gvr.Resource)
	}
	return fmt.Sprintf("/apis/%s/%s/%s", gvr.Group, gvr.Version, gvr.Resource)
}

type jsonMetaHeader struct {
	Metadata struct {
		UID             string            `json:"uid"`
		ResourceVersion string            `json:"resourceVersion"`
		Annotations     map[string]string `json:"annotations"`
	} `json:"metadata"`
}

type jsonListResponse struct {
	Metadata struct {
		ResourceVersion string `json:"resourceVersion"`
		Continue        string `json:"continue"`
	} `json:"metadata"`
	Items []json.RawMessage `json:"items"`
}

type jsonWatchEvent struct {
	Type   string          `json:"type"`
	Object json.RawMessage `json:"object"`
}

type jsonStatusObject struct {
	Kind   string `json:"kind"`
	Code   int    `json:"code"`
	Reason string `json:"reason"`
	Status string `json:"status"`
}

// ListAll performs a paginated List of gvr, streaming each live object to onItem
// and returning the consistent snapshot resourceVersion from ListMeta.
func (c *StreamClient) ListAll(ctx context.Context, gvr schema.GroupVersionResource, onItem func(batch.Event) error) (string, error) {
	var (
		continueToken string
		listRV        string
	)

	for {
		q := url.Values{}
		q.Set("limit", fmt.Sprintf("%d", defaultListPageSize))
		if continueToken != "" {
			q.Set("continue", continueToken)
		}

		reqURL := c.baseURL + resourceURLPath(gvr) + "?" + q.Encode()
		body, ct, err := c.fetchListPageWithRetry(ctx, gvr, reqURL)
		if err != nil {
			return "", err
		}

		if strings.HasPrefix(ct, batch.ContentTypeProtobuf) {
			rv, nextCont, err := decodeProtoListPage(body, onItem)
			if err != nil {
				return "", err
			}
			if listRV == "" {
				listRV = rv
			}
			continueToken = nextCont
		} else {
			rv, nextCont, err := decodeJSONListPage(body, onItem)
			if err != nil {
				return "", err
			}
			if listRV == "" {
				listRV = rv
			}
			continueToken = nextCont
		}

		if continueToken == "" {
			break
		}
	}

	return listRV, nil
}

func (c *StreamClient) fetchListPageWithRetry(ctx context.Context, gvr schema.GroupVersionResource, reqURL string) ([]byte, string, error) {
	var lastErr error
	for attempt := 0; attempt < maxListPageRetries; attempt++ {
		pageCtx, cancel := context.WithTimeout(ctx, c.listPageTimeout)
		req, err := http.NewRequestWithContext(pageCtx, http.MethodGet, reqURL, nil)
		if err != nil {
			cancel()
			return nil, "", err
		}
		req.Header.Set("Accept", c.acceptHeader())

		reqStart := time.Now()
		resp, err := c.httpClient.Do(req)
		reqDur := time.Since(reqStart)
		if err != nil {
			metrics.RecordK8sRequest("LIST", http.MethodGet, 0, reqDur)
			cancel()
			if ctx.Err() != nil {
				return nil, "", ctx.Err()
			}
			lastErr = fmt.Errorf("list %s: %w", gvr.Resource, err)
			if attempt+1 < maxListPageRetries {
				metrics.RecordK8sRetry(http.MethodGet, 0)
			}
		} else {
			metrics.RecordK8sRequest("LIST", http.MethodGet, resp.StatusCode, reqDur)
			body, readErr := io.ReadAll(resp.Body)
			resp.Body.Close()
			cancel()
			if readErr != nil {
				lastErr = fmt.Errorf("read list response %s: %w", gvr.Resource, readErr)
				if attempt+1 < maxListPageRetries {
					metrics.RecordK8sRetry(http.MethodGet, resp.StatusCode)
				}
			} else if resp.StatusCode == http.StatusOK {
				return body, resp.Header.Get("Content-Type"), nil
			} else if resp.StatusCode == http.StatusGone {
				return nil, "", ErrGone
			} else if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
				lastErr = &HTTPError{Operation: "list", Resource: gvr.Resource, StatusCode: resp.StatusCode, Body: string(body)}
				if attempt+1 < maxListPageRetries {
					metrics.RecordK8sRetry(http.MethodGet, resp.StatusCode)
				}
			} else {
				// Non-retryable 4xx (e.g., 401, 403, 404).
				return nil, "", &HTTPError{Operation: "list", Resource: gvr.Resource, StatusCode: resp.StatusCode, Body: string(body)}
			}
		}

		if attempt+1 < maxListPageRetries {
			backoff := time.Duration(200*(1<<attempt)) * time.Millisecond
			jitter := time.Duration(rand.IntN(200)) * time.Millisecond
			select {
			case <-ctx.Done():
				return nil, "", ctx.Err()
			case <-time.After(backoff + jitter):
			}
		}
	}
	return nil, "", lastErr
}

// decodeProtoListPage walks a typed <Kind>List protobuf message (e.g. PodList).
// Every Kubernetes list type encodes ListMeta as field 1 and each item as a
// complete object message in repeated field 2. This is NOT the wire format of
// metav1.List, whose items are RawExtension wrappers, so the generic type
// cannot be used to decode real API server responses.
func decodeProtoListPage(body []byte, onItem func(batch.Event) error) (rv, cont string, err error) {
	inner, _, err := encoder.UnwrapKubernetesProtoEnvelope(body)
	if err != nil {
		return "", "", err
	}
	var meta metav1.ListMeta
	for b := inner; len(b) > 0; {
		num, wtype, n := protowire.ConsumeTag(b)
		if n < 0 {
			return "", "", fmt.Errorf("decode protobuf list: %w", protowire.ParseError(n))
		}
		b = b[n:]
		if wtype != protowire.BytesType || (num != 1 && num != 2) {
			m := protowire.ConsumeFieldValue(num, wtype, b)
			if m < 0 {
				return "", "", fmt.Errorf("decode protobuf list: %w", protowire.ParseError(m))
			}
			b = b[m:]
			continue
		}
		val, m := protowire.ConsumeBytes(b)
		if m < 0 {
			return "", "", fmt.Errorf("decode protobuf list: %w", protowire.ParseError(m))
		}
		b = b[m:]

		if num == 1 {
			if err := meta.Unmarshal(val); err != nil {
				return "", "", fmt.Errorf("unmarshal protobuf ListMeta: %w", err)
			}
			continue
		}
		uid, itemRV, err := encoder.ExtractObjectMetaFromProto(val)
		if err != nil {
			return "", "", fmt.Errorf("decode protobuf list item metadata: %w", err)
		}
		if err := onItem(batch.Event{
			UID:             uid,
			ResourceVersion: itemRV,
			Op:              batch.OpList,
			ContentType:     batch.ContentTypeProtobuf,
			Raw:             val,
		}); err != nil {
			return "", "", err
		}
	}
	return meta.ResourceVersion, meta.Continue, nil
}

func decodeJSONListPage(body []byte, onItem func(batch.Event) error) (rv, cont string, err error) {
	var list jsonListResponse
	if err := json.Unmarshal(body, &list); err != nil {
		return "", "", fmt.Errorf("unmarshal json list: %w", err)
	}
	for _, item := range list.Items {
		var hdr jsonMetaHeader
		_ = json.Unmarshal(item, &hdr)
		if err := onItem(batch.Event{
			UID:             hdr.Metadata.UID,
			ResourceVersion: hdr.Metadata.ResourceVersion,
			Op:              batch.OpList,
			ContentType:     batch.ContentTypeJSON,
			Raw:             item,
		}); err != nil {
			return "", "", err
		}
	}
	return list.Metadata.ResourceVersion, list.Metadata.Continue, nil
}

// WatchList streams the initial resource state using Kubernetes 1.30+ WatchList
// (sendInitialEvents=true&resourceVersionMatch=NotOlderThan&allowWatchBookmarks=true),
// returning (listRV, true, nil) once the k8s.io/initial-events-end="true" bookmark
// arrives. If the server rejects WatchList (HTTP 400/405/422/501), it returns
// ("", false, nil) so callers can fall back to paginated ListAll.
//
// Initial objects are delivered with Op LIST. Changes that race with the initial
// sync are delivered before the end bookmark as MODIFIED or DELETED events with
// their original Op, and callers must apply them: the returned listRV is past
// them, so a subsequent watch will not replay them.
//
// The stream is aborted if the server sends nothing for listPageTimeout, so a
// half-open connection cannot block the caller forever.
func (c *StreamClient) WatchList(ctx context.Context, gvr schema.GroupVersionResource, onItem func(batch.Event) error) (string, bool, error) {
	q := url.Values{}
	q.Set("watch", "true")
	q.Set("sendInitialEvents", "true")
	q.Set("resourceVersionMatch", "NotOlderThan")
	q.Set("allowWatchBookmarks", "true")

	idleCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	idle := time.AfterFunc(c.listPageTimeout, func() { cancel(errWatchListIdle) })
	defer idle.Stop()
	timedOut := func() bool {
		return ctx.Err() == nil && errors.Is(context.Cause(idleCtx), errWatchListIdle)
	}
	idleErr := fmt.Errorf("watchlist %s: no data received for %s: %w", gvr.Resource, c.listPageTimeout, context.DeadlineExceeded)

	reqURL := c.baseURL + resourceURLPath(gvr) + "?" + q.Encode()
	req, err := http.NewRequestWithContext(idleCtx, http.MethodGet, reqURL, nil)
	if err != nil {
		return "", false, err
	}
	req.Header.Set("Accept", c.acceptHeader())

	resp, err := c.httpClient.Do(req)
	if err != nil {
		metrics.RecordK8sRequest("WATCH", http.MethodGet, 0, 0)
		if timedOut() {
			return "", false, idleErr
		}
		return "", false, fmt.Errorf("watchlist %s: %w", gvr.Resource, err)
	}
	metrics.RecordK8sRequest("WATCH", http.MethodGet, resp.StatusCode, 0)
	defer resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusBadRequest, http.StatusMethodNotAllowed, http.StatusUnprocessableEntity, http.StatusNotImplemented:
		return "", false, nil
	case http.StatusGone:
		return "", true, ErrGone
	case http.StatusOK:
	default:
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return "", false, &HTTPError{Operation: "watchlist", Resource: gvr.Resource, StatusCode: resp.StatusCode, Body: string(body)}
	}

	ct := resp.Header.Get("Content-Type")
	delivered := false
	deliver := func(ev batch.Event) error {
		delivered = true
		return onItem(ev)
	}
	body := &idleTimeoutReader{r: resp.Body, timer: idle, timeout: c.listPageTimeout}
	var rv string
	if strings.HasPrefix(ct, batch.ContentTypeProtobuf) {
		rv, err = readProtoWatchList(body, deliver)
	} else {
		rv, err = readJSONWatchList(body, deliver)
	}
	if err != nil && timedOut() {
		if !delivered {
			// The server accepted the request but never started the initial
			// sync (e.g. it ignores sendInitialEvents); use a plain List.
			return "", false, nil
		}
		return "", true, idleErr
	}
	return rv, true, err
}

var errWatchListIdle = errors.New("watchlist stream idle")

// idleTimeoutReader arms timer only while blocked in Read, so time the caller
// spends processing events does not count as the server being idle.
type idleTimeoutReader struct {
	r       io.Reader
	timer   *time.Timer
	timeout time.Duration
}

func (t *idleTimeoutReader) Read(p []byte) (int, error) {
	t.timer.Reset(t.timeout)
	defer t.timer.Stop()
	return t.r.Read(p)
}

// watchListOp maps a pre-bookmark WatchList event type to a batch Op.
func watchListOp(eventType string) string {
	if eventType == batch.OpAdded {
		return batch.OpList
	}
	return eventType
}

func readProtoWatchList(r io.Reader, onItem func(batch.Event) error) (string, error) {
	var lenBuf [4]byte
	for {
		if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
			return "", fmt.Errorf("watchlist proto stream ended before initial-events-end bookmark: %w", err)
		}
		frameLen := binary.BigEndian.Uint32(lenBuf[:])
		frame := make([]byte, frameLen)
		if _, err := io.ReadFull(r, frame); err != nil {
			return "", err
		}
		var we metav1.WatchEvent
		if err := we.Unmarshal(frame); err != nil {
			return "", fmt.Errorf("unmarshal proto WatchList event: %w", err)
		}
		inner, itemCT, err := encoder.UnwrapKubernetesProtoEnvelope(we.Object.Raw)
		if err != nil {
			return "", err
		}
		if itemCT == "" {
			itemCT = batch.ContentTypeProtobuf
		}

		switch we.Type {
		case "ERROR":
			var st metav1.Status
			if err := st.Unmarshal(inner); err == nil && (st.Code == http.StatusGone || st.Reason == metav1.StatusReasonExpired) {
				return "", ErrGone
			}
			return "", fmt.Errorf("watchlist error: %s", st.Message)
		case "BOOKMARK":
			var partial metav1.PartialObjectMetadata
			if err := partial.Unmarshal(inner); err == nil {
				if partial.Annotations[metav1.InitialEventsAnnotationKey] == "true" {
					return partial.ResourceVersion, nil
				}
			}
		case batch.OpAdded, batch.OpModified, batch.OpDeleted:
			uid, rv, err := encoder.ExtractObjectMetaFromProto(inner)
			if err != nil {
				return "", err
			}
			if err := onItem(batch.Event{
				UID:             uid,
				ResourceVersion: rv,
				Op:              watchListOp(we.Type),
				ContentType:     itemCT,
				Raw:             inner,
			}); err != nil {
				return "", err
			}
		}
	}
}

func readJSONWatchList(r io.Reader, onItem func(batch.Event) error) (string, error) {
	dec := json.NewDecoder(r)
	for {
		var we jsonWatchEvent
		if err := dec.Decode(&we); err != nil {
			return "", fmt.Errorf("watchlist json stream ended before initial-events-end bookmark: %w", err)
		}
		switch we.Type {
		case "ERROR":
			var st jsonStatusObject
			if err := json.Unmarshal(we.Object, &st); err == nil && (st.Code == http.StatusGone || st.Reason == "Expired") {
				return "", ErrGone
			}
			return "", fmt.Errorf("watchlist error: %s", string(we.Object))
		case "BOOKMARK":
			var hdr jsonMetaHeader
			_ = json.Unmarshal(we.Object, &hdr)
			if hdr.Metadata.Annotations[metav1.InitialEventsAnnotationKey] == "true" {
				return hdr.Metadata.ResourceVersion, nil
			}
		case batch.OpAdded, batch.OpModified, batch.OpDeleted:
			var hdr jsonMetaHeader
			_ = json.Unmarshal(we.Object, &hdr)
			if err := onItem(batch.Event{
				UID:             hdr.Metadata.UID,
				ResourceVersion: hdr.Metadata.ResourceVersion,
				Op:              watchListOp(we.Type),
				ContentType:     batch.ContentTypeJSON,
				Raw:             we.Object,
			}); err != nil {
				return "", err
			}
		}
	}
}

// WatchFrom opens a watch stream starting at resourceVersion with bookmarks
// enabled. It returns ErrGone if the API server rejects the resourceVersion
// with 410 Gone, or nil when the server cleanly closes the watch stream.
func (c *StreamClient) WatchFrom(
	ctx context.Context,
	gvr schema.GroupVersionResource,
	resourceVersion string,
	onEvent func(batch.Event) error,
	onBookmark func(rv string) error,
) error {
	q := url.Values{}
	q.Set("watch", "true")
	q.Set("allowWatchBookmarks", "true")
	if c.watchTimeout > 0 {
		// Bounded server-side watch timeout prevents silently-dropped TCP connections
		// behind cloud load balancers from hanging indefinitely.
		q.Set("timeoutSeconds", fmt.Sprintf("%d", max(1, int(c.watchTimeout.Seconds()))))
	}
	if resourceVersion != "" {
		q.Set("resourceVersion", resourceVersion)
	}

	reqURL := c.baseURL + resourceURLPath(gvr) + "?" + q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", c.acceptHeader())

	resp, err := c.httpClient.Do(req)
	if err != nil {
		metrics.RecordK8sRequest("WATCH", http.MethodGet, 0, 0)
		return fmt.Errorf("watch %s: %w", gvr.Resource, err)
	}
	metrics.RecordK8sRequest("WATCH", http.MethodGet, resp.StatusCode, 0)
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusGone {
		return ErrGone
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return &HTTPError{Operation: "watch", Resource: gvr.Resource, StatusCode: resp.StatusCode, Body: string(body)}
	}

	ct := resp.Header.Get("Content-Type")
	if strings.HasPrefix(ct, batch.ContentTypeProtobuf) {
		return readProtoWatchStream(resp.Body, onEvent, onBookmark)
	}
	return readJSONWatchStream(resp.Body, onEvent, onBookmark)
}

func readProtoWatchStream(r io.Reader, onEvent func(batch.Event) error, onBookmark func(string) error) error {
	var lenBuf [4]byte
	for {
		if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return nil
			}
			return err
		}
		frameLen := binary.BigEndian.Uint32(lenBuf[:])
		frame := make([]byte, frameLen)
		if _, err := io.ReadFull(r, frame); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}

		var we metav1.WatchEvent
		if err := we.Unmarshal(frame); err != nil {
			return fmt.Errorf("unmarshal proto WatchEvent: %w", err)
		}

		inner, itemCT, err := encoder.UnwrapKubernetesProtoEnvelope(we.Object.Raw)
		if err != nil {
			return err
		}
		if itemCT == "" {
			itemCT = batch.ContentTypeProtobuf
		}

		switch we.Type {
		case "ERROR":
			var st metav1.Status
			if err := st.Unmarshal(inner); err == nil && (st.Code == http.StatusGone || st.Reason == metav1.StatusReasonExpired) {
				return ErrGone
			}
			return fmt.Errorf("watch error event: %s", st.Message)

		case "BOOKMARK":
			_, rv, err := encoder.ExtractObjectMetaFromProto(inner)
			if err != nil {
				return err
			}
			if onBookmark != nil && rv != "" {
				if err := onBookmark(rv); err != nil {
					return err
				}
			}

		case batch.OpAdded, batch.OpModified, batch.OpDeleted:
			uid, rv, err := encoder.ExtractObjectMetaFromProto(inner)
			if err != nil {
				return err
			}
			if err := onEvent(batch.Event{
				UID:             uid,
				ResourceVersion: rv,
				Op:              we.Type,
				ContentType:     itemCT,
				Raw:             inner,
			}); err != nil {
				return err
			}
		}
	}
}

func readJSONWatchStream(r io.Reader, onEvent func(batch.Event) error, onBookmark func(string) error) error {
	dec := json.NewDecoder(r)
	for {
		var we jsonWatchEvent
		if err := dec.Decode(&we); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}

		switch we.Type {
		case "ERROR":
			var st jsonStatusObject
			if err := json.Unmarshal(we.Object, &st); err == nil && (st.Code == http.StatusGone || st.Reason == "Expired") {
				return ErrGone
			}
			return fmt.Errorf("watch error event: %s", string(we.Object))

		case "BOOKMARK":
			var hdr jsonMetaHeader
			_ = json.Unmarshal(we.Object, &hdr)
			if onBookmark != nil && hdr.Metadata.ResourceVersion != "" {
				if err := onBookmark(hdr.Metadata.ResourceVersion); err != nil {
					return err
				}
			}

		case batch.OpAdded, batch.OpModified, batch.OpDeleted:
			var hdr jsonMetaHeader
			_ = json.Unmarshal(we.Object, &hdr)
			if err := onEvent(batch.Event{
				UID:             hdr.Metadata.UID,
				ResourceVersion: hdr.Metadata.ResourceVersion,
				Op:              we.Type,
				ContentType:     batch.ContentTypeJSON,
				Raw:             we.Object,
			}); err != nil {
				return err
			}
		}
	}
}
