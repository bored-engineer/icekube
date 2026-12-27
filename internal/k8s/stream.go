package k8s

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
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

	acceptMetadataOnly      = "application/vnd.kubernetes.protobuf;as=PartialObjectMetadata;g=meta.k8s.io;v=v1, application/json;as=PartialObjectMetadata;g=meta.k8s.io;v=v1;q=0.9, application/json;q=0.8"
	acceptMetadataListOnly  = "application/vnd.kubernetes.protobuf;as=PartialObjectMetadataList;g=meta.k8s.io;v=v1, application/json;as=PartialObjectMetadataList;g=meta.k8s.io;v=v1;q=0.9, application/json;q=0.8"
	maxListPageRetries      = 3
	maxProtoWatchFrameBytes = 64 << 20 // 64 MiB guard against corrupt/non-proto frames
)

// ErrGone is returned by WatchFrom when the Kubernetes API server responds with
// 410 Gone (the requested resourceVersion has been compacted from etcd).
var ErrGone = errors.New("kubernetes watch resourceVersion expired (410 Gone)")

// ErrListExpired is returned by ListAll when the snapshot being paged through was
// compacted before the last page. Items already delivered must be discarded.
var ErrListExpired = errors.New("kubernetes list continue token expired (410 Gone)")

// ErrUnavailable marks transport failures at Kubernetes request boundaries.
// Catalog and schema requests may return identical network errors and must
// never independently authorize stale cleanup.
var ErrUnavailable = errors.New("Kubernetes source unavailable")

func transportFailure(err error) error {
	var op *net.OpError
	if isTimeoutErr(err) || errors.As(err, &op) {
		return fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	return err
}

// IsUnavailable counts only failed source requests or an absent resource.
// Authorization, throttling and protocol errors do not establish absence.
func IsUnavailable(err error) bool {
	var status *HTTPError
	return errors.Is(err, ErrUnavailable) || (errors.As(err, &status) &&
		(status.StatusCode == http.StatusNotFound || status.StatusCode >= 500))
}

// HTTPError represents a non-200 HTTP response from a Kubernetes API server.
type HTTPError struct {
	Operation  string
	Resource   string
	StatusCode int
	Body       string
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("%s %s: HTTP %d: %s", e.Operation, e.Resource, e.StatusCode, statusMessage(e.Body))
}

// statusMessage returns the message of a Protobuf-encoded Status, which would
// otherwise end up as binary in logs and icekube_errors, or else body as is.
func statusMessage(body string) string {
	raw, ok := strings.CutPrefix(body, "k8s\x00")
	if !ok {
		return body
	}
	var envelope runtime.Unknown
	var status metav1.Status
	if envelope.Unmarshal([]byte(raw)) != nil || status.Unmarshal(envelope.Raw) != nil || status.Message == "" {
		return body
	}
	return status.Message
}

// StreamClient performs stateless, Protobuf-first List and Watch calls directly
// against a Kubernetes API server without maintaining an Informer cache.
type StreamClient struct {
	baseURL         string
	httpClient      *http.Client
	preferJSON      bool
	listPageTimeout time.Duration
	watchTimeout    time.Duration
	listPageSize    int64
	watchGrace      time.Duration // how long past watchTimeout a server may keep a watch open
	onWatchOpen     func()
	unpaged         bool
	skipWatchList   bool
}

// NewStreamClient constructs a StreamClient from a Kubernetes rest.Config.
func NewStreamClient(cfg *rest.Config, preferJSON bool) (*StreamClient, error) {
	return NewStreamClientWithHTTPClient(cfg, nil, preferJSON)
}

// NewStreamClientWithHTTPClient constructs a StreamClient reusing hc if non-nil,
// allowing multiple resource streams on the same cluster to share HTTP/2 connections
// and cached credentials.
func NewStreamClientWithHTTPClient(cfg *rest.Config, hc *http.Client, preferJSON bool) (*StreamClient, error) {
	if hc == nil {
		var err error
		hc, err = rest.HTTPClientFor(cfg)
		if err != nil {
			return nil, fmt.Errorf("build http client: %w", err)
		}
	}
	// Like client-go, accept a server without a scheme ("host:port").
	base, _, err := rest.DefaultServerUrlFor(cfg)
	if err != nil {
		return nil, fmt.Errorf("parse server %q: %w", cfg.Host, err)
	}
	return &StreamClient{
		baseURL:         strings.TrimRight(base.String(), "/"),
		httpClient:      hc,
		preferJSON:      preferJSON,
		listPageTimeout: 30 * time.Second,
		watchTimeout:    5 * time.Minute,
		watchGrace:      30 * time.Second,
		listPageSize:    defaultListPageSize,
	}, nil
}

// SetOnWatchOpen registers a callback invoked whenever the server accepts a WatchFrom.
func (c *StreamClient) SetOnWatchOpen(fn func()) {
	c.onWatchOpen = fn
}

// DisablePaging makes ListAll fetch everything in a single request, which cannot
// expire midway.
func (c *StreamClient) DisablePaging() {
	c.unpaged = true
}

// ClusterUID returns the UID of the kube-system namespace, which identifies a
// cluster for its whole lifetime, or "" if it cannot be read (e.g. RBAC forbids
// it). Refresh on reconnect because an endpoint can change clusters.
func (c *StreamClient) ClusterUID(ctx context.Context) string {
	var uid string
	err := c.getMetadata(ctx, "/api/v1/namespaces/kube-system", "namespaces", acceptMetadataOnly, func(body []byte, isProto bool) error {
		if isProto {
			inner, _, err := encoder.UnwrapKubernetesProtoEnvelope(body)
			if err != nil {
				return err
			}
			u, _, err := encoder.ExtractObjectMetaFromProto(inner)
			uid = u
			return err
		}
		var hdr jsonMetaHeader
		if err := json.Unmarshal(body, &hdr); err != nil {
			return err
		}
		uid = hdr.Metadata.UID
		return nil
	})
	if err != nil {
		return ""
	}
	return uid
}

// CurrentRV returns the server's current resourceVersion for gvr, using a
// consistent single-item List. A value below one seen earlier means the cluster
// was rebuilt or its etcd restored from a backup.
func (c *StreamClient) CurrentRV(ctx context.Context, gvr schema.GroupVersionResource) (string, error) {
	var rv string
	err := c.getMetadata(ctx, resourceURLPath(gvr)+"?limit=1", gvr.Resource, acceptMetadataListOnly, func(body []byte, isProto bool) error {
		if isProto {
			inner, _, err := encoder.UnwrapKubernetesProtoEnvelope(body)
			if err != nil {
				return err
			}
			fields, err := encoder.BytesFields(inner)
			if err != nil {
				return err
			}
			var meta metav1.ListMeta
			if err := meta.Unmarshal(fields[1]); err != nil {
				return err
			}
			rv = meta.ResourceVersion
			return nil
		}
		var list jsonListResponse
		if err := json.Unmarshal(body, &list); err != nil {
			return err
		}
		rv = list.Metadata.ResourceVersion
		return nil
	})
	if err != nil {
		return "", err
	}
	return rv, nil
}

func (c *StreamClient) getMetadata(ctx context.Context, path, resource, accept string, decode func(body []byte, isProto bool) error) error {
	ctx, cancel := context.WithTimeout(ctx, c.listPageTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+path, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", accept)
	start := time.Now()
	resp, err := c.httpClient.Do(req)
	if err != nil {
		metrics.RecordK8sRequest("GET", http.MethodGet, 0, time.Since(start))
		return fmt.Errorf("get %s: %w", resource, transportFailure(err))
	}
	defer resp.Body.Close()
	metrics.RecordK8sRequest("GET", http.MethodGet, resp.StatusCode, time.Since(start))
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return &HTTPError{Operation: "get", Resource: resource, StatusCode: resp.StatusCode, Body: string(body)}
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("read %s response: %w", resource, err)
	}
	isProto := strings.HasPrefix(resp.Header.Get("Content-Type"), batch.ContentTypeProtobuf)
	if err := decode(body, isProto); err != nil {
		return fmt.Errorf("decode %s response: %w", resource, err)
	}
	return nil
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

// SetListPageSize configures how many objects ListAll requests at once.
func (c *StreamClient) SetListPageSize(n int64) {
	if n > 0 {
		c.listPageSize = n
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
}

type jsonWatchEvent struct {
	Type   string          `json:"type"`
	Object json.RawMessage `json:"object"`
}

// Decode the whole status before trusting its code. Both decoders can
// populate Code before encountering an invalid field later in the frame.
func watchError(operation string, raw []byte, protobuf bool) error {
	var st metav1.Status
	var err error
	if protobuf {
		err = st.Unmarshal(raw)
	} else {
		err = json.Unmarshal(raw, &st)
	}
	if err != nil {
		return fmt.Errorf("decode %s error status: %w", operation, err)
	}
	if st.Code == http.StatusGone || st.Reason == metav1.StatusReasonExpired {
		return ErrGone
	}
	if st.Code < 400 || st.Code > 599 {
		return fmt.Errorf("%s error with invalid status code %d: %s", operation, st.Code, st.Message)
	}
	return &HTTPError{Operation: operation, Resource: "event", StatusCode: int(st.Code), Body: st.Message}
}

// An invalid item must abort the entire staged list or watch before its cursor
// can advance. Bookmarks carry only a cursor and bypass this check.
func checkedItems(deliver func(batch.Event) error) func(batch.Event) error {
	return func(ev batch.Event) error {
		if ev.UID == "" || ev.ResourceVersion == "" {
			return fmt.Errorf("%s object missing metadata.uid or metadata.resourceVersion", ev.Op)
		}
		return deliver(ev)
	}
}

// checkedList keeps one UID set for the whole snapshot, across all page
// and staging boundaries. WatchList changes may revisit an initial object.
func checkedList(deliver func(batch.Event) error) func(batch.Event) error {
	seen := make(map[string]struct{})
	return checkedItems(func(ev batch.Event) error {
		if ev.Op == batch.OpList {
			if _, exists := seen[ev.UID]; exists {
				return fmt.Errorf("duplicate initial object UID %q", ev.UID)
			}
			seen[ev.UID] = struct{}{}
		}
		return deliver(ev)
	})
}

// ListAll performs a paginated List of gvr, streaming each live object to onItem
// and returning the consistent snapshot resourceVersion from ListMeta.
func (c *StreamClient) ListAll(ctx context.Context, gvr schema.GroupVersionResource, onItem func(batch.Event) error) (string, error) {
	onItem = checkedList(onItem)
	seen := make(map[string]bool)
	var (
		continueToken string
		listRV        string
	)

	for {
		q := url.Values{}
		if !c.unpaged {
			q.Set("limit", fmt.Sprintf("%d", c.listPageSize))
		}
		if continueToken != "" {
			q.Set("continue", continueToken)
		}

		reqURL := c.baseURL + resourceURLPath(gvr) + "?" + q.Encode()
		rv, nextCont, err := c.fetchListPageWithRetry(ctx, gvr, reqURL, onItem)
		if errors.Is(err, ErrGone) && continueToken != "" {
			return "", ErrListExpired
		}
		if err != nil {
			return "", err
		}
		if listRV == "" {
			listRV = rv
		} else if rv != listRV {
			return "", fmt.Errorf("list %s changed resourceVersion between pages: %q to %q", gvr.Resource, listRV, rv)
		}
		if seen[nextCont] {
			return "", fmt.Errorf("list %s repeated a continuation token", gvr.Resource)
		}
		seen[nextCont] = true
		continueToken = nextCont
		if continueToken == "" {
			break
		}
	}

	return listRV, nil
}

func (c *StreamClient) fetchListPageWithRetry(ctx context.Context, gvr schema.GroupVersionResource, reqURL string, onItem func(batch.Event) error) (string, string, error) {
	timeout := c.listPageTimeout
	if c.unpaged {
		timeout *= 10 // the response holds every object instead of one page
	}
	var lastErr error
	for attempt := 0; attempt < maxListPageRetries; attempt++ {
		// Only waiting for the server counts towards the timeout. Items are handed
		// over while the response is still being read, and uploading them to object
		// storage may well take longer than the server needs to send them.
		pageCtx, cancelCause := context.WithCancelCause(ctx)
		idle := time.AfterFunc(timeout, func() { cancelCause(errListIdle) })
		cancel := func() {
			idle.Stop()
			cancelCause(nil)
		}
		withCause := func(err error) error {
			if ctx.Err() == nil && errors.Is(context.Cause(pageCtx), errListIdle) {
				return fmt.Errorf("server sent nothing for %s: %w", timeout, context.DeadlineExceeded)
			}
			return err
		}
		req, err := http.NewRequestWithContext(pageCtx, http.MethodGet, reqURL, nil)
		if err != nil {
			cancel()
			return "", "", err
		}
		if c.unpaged {
			req.Header.Set("Accept", acceptJSONOnly)
		} else {
			req.Header.Set("Accept", c.acceptHeader())
		}

		reqStart := time.Now()
		resp, err := c.httpClient.Do(req)
		reqDur := time.Since(reqStart)
		if err != nil {
			metrics.RecordK8sRequest("LIST", http.MethodGet, 0, reqDur)
			err = withCause(err)
			cancel()
			if ctx.Err() != nil {
				return "", "", ctx.Err()
			}
			lastErr = fmt.Errorf("list %s: %w", gvr.Resource, transportFailure(err))
			if attempt+1 < maxListPageRetries {
				metrics.RecordK8sRetry(http.MethodGet, 0)
			}
		} else {
			metrics.RecordK8sRequest("LIST", http.MethodGet, resp.StatusCode, reqDur)
			respBody := &idleTimeoutReader{r: resp.Body, timer: idle, timeout: timeout}
			// Never retry a partially delivered page in place. The runner
			// discards all staged files on a streaming decode error.
			if resp.StatusCode == http.StatusOK && !strings.HasPrefix(resp.Header.Get("Content-Type"), batch.ContentTypeProtobuf) {
				rv, next, err := streamJSONList(respBody, onItem)
				if err != nil {
					err = withCause(err)
				}
				resp.Body.Close()
				cancel()
				return rv, next, err
			}
			body, readErr := io.ReadAll(respBody)
			if readErr != nil {
				readErr = withCause(readErr)
			}
			resp.Body.Close()
			cancel()
			if readErr != nil {
				lastErr = fmt.Errorf("read list response %s: %w", gvr.Resource, readErr)
				if attempt+1 < maxListPageRetries {
					metrics.RecordK8sRetry(http.MethodGet, resp.StatusCode)
				}
			} else if resp.StatusCode == http.StatusOK {
				return decodeProtoListPage(body, onItem)
			} else if resp.StatusCode == http.StatusGone {
				return "", "", ErrGone
			} else if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
				lastErr = &HTTPError{Operation: "list", Resource: gvr.Resource, StatusCode: resp.StatusCode, Body: string(body)}
				if attempt+1 < maxListPageRetries {
					metrics.RecordK8sRetry(http.MethodGet, resp.StatusCode)
				}
			} else {
				// Non-retryable 4xx (e.g., 401, 403, 404).
				return "", "", &HTTPError{Operation: "list", Resource: gvr.Resource, StatusCode: resp.StatusCode, Body: string(body)}
			}
		}

		if attempt+1 < maxListPageRetries {
			backoff := time.Duration(200*(1<<attempt)) * time.Millisecond
			jitter := time.Duration(rand.IntN(200)) * time.Millisecond
			select {
			case <-ctx.Done():
				return "", "", ctx.Err()
			case <-time.After(backoff + jitter):
			}
		}
	}
	return "", "", lastErr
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
	if meta.ResourceVersion == "" {
		return "", "", errors.New("incomplete Kubernetes protobuf list: missing resourceVersion")
	}
	return meta.ResourceVersion, meta.Continue, nil
}

// streamJSONList decodes one object at a time, including when a paged
// request expired and the retry must fetch the entire collection.
func streamJSONList(r io.Reader, onItem func(batch.Event) error) (string, string, error) {
	dec := json.NewDecoder(r)
	var list jsonListResponse
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		return "", "", fmt.Errorf("invalid list header %v: %v", tok, err)
	}
	seenItems := false
	for dec.More() {
		name, err := dec.Token()
		if err != nil {
			return "", "", err
		}
		switch name {
		case "metadata":
			if err := dec.Decode(&list.Metadata); err != nil {
				return "", "", err
			}
		case "items":
			tok, err := dec.Token()
			if err != nil {
				return "", "", err
			}
			seenItems = true
			if tok == nil {
				continue
			}
			if tok != json.Delim('[') {
				return "", "", errors.New("expected list items array")
			}
			for dec.More() {
				var item json.RawMessage
				if err := dec.Decode(&item); err != nil {
					return "", "", err
				}
				var hdr jsonMetaHeader
				if err := json.Unmarshal(item, &hdr); err != nil {
					return "", "", err
				}
				if err := onItem(batch.Event{UID: hdr.Metadata.UID, ResourceVersion: hdr.Metadata.ResourceVersion, Op: batch.OpList, ContentType: batch.ContentTypeJSON, Raw: item}); err != nil {
					return "", "", err
				}
			}
			if _, err := dec.Token(); err != nil {
				return "", "", err
			}
		default:
			var skip json.RawMessage
			if err := dec.Decode(&skip); err != nil {
				return "", "", err
			}
		}
	}
	if _, err := dec.Token(); err != nil {
		return "", "", err
	}
	if !seenItems || list.Metadata.ResourceVersion == "" {
		return "", "", errors.New("incomplete Kubernetes list")
	}
	return list.Metadata.ResourceVersion, list.Metadata.Continue, nil
}

var ErrWatchListIncomplete = errors.New("initial watch did not complete")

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
	onItem = checkedList(onItem)
	if c.skipWatchList {
		return "", false, nil
	}
	q := url.Values{}
	q.Set("watch", "true")
	q.Set("sendInitialEvents", "true")
	q.Set("resourceVersionMatch", "NotOlderThan")
	q.Set("allowWatchBookmarks", "true")

	idleCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	idle := time.AfterFunc(c.listPageTimeout, func() { cancel(errWatchListIdle) })
	defer idle.Stop()
	// Ordinary watches may keep streaming forever without a sync bookmark.
	absolute := time.AfterFunc(4*c.listPageTimeout, func() { cancel(errWatchListIdle) })
	defer absolute.Stop()
	timedOut := func() bool {
		return ctx.Err() == nil && errors.Is(context.Cause(idleCtx), errWatchListIdle)
	}
	idleErr := fmt.Errorf("watchlist %s: initial sync timed out (idle limit %s): %w", gvr.Resource, c.listPageTimeout, context.DeadlineExceeded)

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
			// Something may be withholding the response headers until the first event,
			// which never comes for an empty resource. If the server is unreachable
			// instead, the List will fail as well.
			return "", false, nil
		}
		return "", false, fmt.Errorf("watchlist %s: %w", gvr.Resource, transportFailure(err))
	}
	metrics.RecordK8sRequest("WATCH", http.MethodGet, resp.StatusCode, 0)
	defer resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusBadRequest, http.StatusMethodNotAllowed, http.StatusUnprocessableEntity, http.StatusNotImplemented:
		c.skipWatchList = true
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
	var callbackErr error
	deliver := func(ev batch.Event) error {
		delivered = true
		callbackErr = onItem(ev)
		if errors.Is(callbackErr, ErrWatchListIncomplete) {
			c.skipWatchList = true
		}
		return callbackErr
	}
	body := &idleTimeoutReader{r: resp.Body, timer: idle, timeout: c.listPageTimeout}
	var rv string
	if strings.HasPrefix(ct, batch.ContentTypeProtobuf) {
		rv, err = readProtoWatchList(body, deliver)
	} else {
		rv, err = readJSONWatchList(body, deliver)
	}
	if callbackErr != nil {
		return "", true, callbackErr
	}
	if ctx.Err() == nil && (errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)) {
		c.skipWatchList = true
		if !delivered {
			return "", false, nil
		}
		return "", true, errors.Join(ErrWatchListIncomplete, err)
	}
	if err != nil && timedOut() {
		if !delivered {
			// The server accepted the request but never started the initial
			// sync (e.g. it ignores sendInitialEvents); use a plain List.
			return "", false, nil
		}
		c.skipWatchList = true
		return "", true, errors.Join(ErrWatchListIncomplete, idleErr)
	}
	return rv, true, err
}

var (
	errWatchListIdle = errors.New("watchlist stream idle")
	errListIdle      = errors.New("list response idle")
)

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

var protoBufReaderPool = sync.Pool{
	New: func() any { return bufio.NewReaderSize(nil, 64<<10) },
}

// decodeProtoWatchEvent returns the parts of a metav1.WatchEvent, which refer to frame.
func decodeProtoWatchEvent(frame []byte) (eventType string, object []byte, err error) {
	event, err := encoder.BytesFields(frame)
	if err != nil {
		return "", nil, err
	}
	extension, err := encoder.BytesFields(event[2])
	switch string(event[1]) {
	case batch.OpAdded:
		eventType = batch.OpAdded
	case batch.OpModified:
		eventType = batch.OpModified
	case batch.OpDeleted:
		eventType = batch.OpDeleted
	case "BOOKMARK":
		eventType = "BOOKMARK"
	case "ERROR":
		eventType = "ERROR"
	default:
		eventType = string(event[1])
	}
	return eventType, extension[1], err
}

const (
	protoWatchListSlabSize  = 256 << 10
	protoWatchListSlabLimit = 64 << 10
)

func readProtoWatchList(r io.Reader, onItem func(batch.Event) error) (string, error) {
	br := protoBufReaderPool.Get().(*bufio.Reader)
	br.Reset(r)
	defer func() {
		br.Reset(nil)
		protoBufReaderPool.Put(br)
	}()

	var (
		lenBuf [4]byte
		slab   []byte
	)
	for {
		if _, err := io.ReadFull(br, lenBuf[:]); err != nil {
			return "", fmt.Errorf("watchlist proto stream ended before initial-events-end bookmark: %w", err)
		}
		frameLen := binary.BigEndian.Uint32(lenBuf[:])
		if frameLen > maxProtoWatchFrameBytes {
			return "", fmt.Errorf("watchlist proto frame size %d exceeds limit %d", frameLen, maxProtoWatchFrameBytes)
		}
		var frame []byte
		if frameLen <= protoWatchListSlabLimit {
			if len(slab) < int(frameLen) {
				slab = make([]byte, protoWatchListSlabSize)
			}
			frame = slab[:frameLen:frameLen]
			slab = slab[frameLen:]
		} else {
			frame = make([]byte, frameLen)
		}
		if _, err := io.ReadFull(br, frame); err != nil {
			return "", err
		}
		eventType, object, err := decodeProtoWatchEvent(frame)
		if err != nil {
			return "", fmt.Errorf("unmarshal proto WatchList event: %w", err)
		}
		inner, itemCT, err := encoder.UnwrapKubernetesProtoEnvelope(object)
		if err != nil {
			return "", err
		}
		if itemCT == "" {
			itemCT = batch.ContentTypeProtobuf
		}

		switch eventType {
		case "ERROR":
			return "", watchError("watchlist", inner, true)
		case "BOOKMARK":
			var partial metav1.PartialObjectMetadata
			if err := partial.Unmarshal(inner); err == nil {
				if partial.Annotations[metav1.InitialEventsAnnotationKey] == "true" {
					if partial.ResourceVersion == "" {
						return "", errors.New("watchlist proto initial-events-end bookmark missing resourceVersion")
					}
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
				Op:              watchListOp(eventType),
				ContentType:     itemCT,
				Raw:             inner,
			}); err != nil {
				return "", err
			}
		default:
			return "", fmt.Errorf("unexpected watch event type %q", eventType)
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
			return "", watchError("watchlist", we.Object, false)
		case "BOOKMARK":
			var hdr jsonMetaHeader
			if err := json.Unmarshal(we.Object, &hdr); err != nil {
				return "", fmt.Errorf("decode watchlist json bookmark: %w", err)
			}
			if hdr.Metadata.Annotations[metav1.InitialEventsAnnotationKey] == "true" {
				if hdr.Metadata.ResourceVersion == "" {
					return "", errors.New("watchlist json initial-events-end bookmark missing resourceVersion")
				}
				return hdr.Metadata.ResourceVersion, nil
			}
		case batch.OpAdded, batch.OpModified, batch.OpDeleted:
			var hdr jsonMetaHeader
			if err := json.Unmarshal(we.Object, &hdr); err != nil {
				return "", fmt.Errorf("decode watchlist json object metadata: %w", err)
			}
			if err := onItem(batch.Event{
				UID:             hdr.Metadata.UID,
				ResourceVersion: hdr.Metadata.ResourceVersion,
				Op:              watchListOp(we.Type),
				ContentType:     batch.ContentTypeJSON,
				Raw:             we.Object,
			}); err != nil {
				return "", err
			}
		default:
			return "", fmt.Errorf("unexpected watch event type %q", we.Type)
		}
	}
}

// WatchFrom opens a watch stream starting at resourceVersion with bookmarks
// enabled. It returns ErrGone if the API server rejects the resourceVersion
// with 410 Gone, or nil when the watch ends normally: the server closed it, or
// kept it open past the requested timeout and it was abandoned as stalled.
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
	parent := ctx
	if c.watchTimeout > 0 {
		// The server ends the watch after timeoutSeconds. The client-side deadline
		// covers half-open connections, on which that end would never arrive.
		seconds := max(1, int(c.watchTimeout.Seconds()))
		q.Set("timeoutSeconds", fmt.Sprintf("%d", seconds))
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(seconds)*time.Second+c.watchGrace)
		defer cancel()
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
		return fmt.Errorf("watch %s: %w", gvr.Resource, transportFailure(err))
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

	if c.onWatchOpen != nil {
		c.onWatchOpen()
	}
	// Callback errors must be reported even if the deadline passes meanwhile.
	var callbackErr error
	onEvent = checkedItems(onEvent)
	wrappedEvent := func(ev batch.Event) error {
		callbackErr = onEvent(ev)
		return callbackErr
	}
	var wrappedBookmark func(string) error
	if onBookmark != nil {
		wrappedBookmark = func(rv string) error {
			callbackErr = onBookmark(rv)
			return callbackErr
		}
	}
	ct := resp.Header.Get("Content-Type")
	if strings.HasPrefix(ct, batch.ContentTypeProtobuf) {
		err = readProtoWatchStream(resp.Body, wrappedEvent, wrappedBookmark)
	} else {
		err = readJSONWatchStream(resp.Body, wrappedEvent, wrappedBookmark)
	}
	if err != nil && callbackErr == nil && parent.Err() == nil && errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return nil
	}
	return err
}

// ignoreEOF treats a watch cut off by the server or a proxy, even in the middle of
// an event, as a normal end: the next watch resumes after the last whole event.
func ignoreEOF(err error) error {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return nil
	}
	return err
}

func readProtoWatchStream(r io.Reader, onEvent func(batch.Event) error, onBookmark func(string) error) error {
	br := protoBufReaderPool.Get().(*bufio.Reader)
	br.Reset(r)
	defer func() {
		br.Reset(nil)
		protoBufReaderPool.Put(br)
	}()

	var lenBuf [4]byte
	for {
		if _, err := io.ReadFull(br, lenBuf[:]); err != nil {
			return ignoreEOF(err)
		}
		frameLen := binary.BigEndian.Uint32(lenBuf[:])
		if frameLen > maxProtoWatchFrameBytes {
			return fmt.Errorf("watch proto frame size %d exceeds limit %d", frameLen, maxProtoWatchFrameBytes)
		}
		frame := make([]byte, frameLen)
		if _, err := io.ReadFull(br, frame); err != nil {
			return ignoreEOF(err)
		}

		eventType, object, err := decodeProtoWatchEvent(frame)
		if err != nil {
			return fmt.Errorf("unmarshal proto WatchEvent: %w", err)
		}
		inner, itemCT, err := encoder.UnwrapKubernetesProtoEnvelope(object)
		if err != nil {
			return err
		}
		if itemCT == "" {
			itemCT = batch.ContentTypeProtobuf
		}

		switch eventType {
		case "ERROR":
			return watchError("watch", inner, true)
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
				Op:              eventType,
				ContentType:     itemCT,
				Raw:             inner,
			}); err != nil {
				return err
			}
		default:
			return fmt.Errorf("unexpected watch event type %q", eventType)
		}
	}
}

func readJSONWatchStream(r io.Reader, onEvent func(batch.Event) error, onBookmark func(string) error) error {
	dec := json.NewDecoder(r)
	for {
		var we jsonWatchEvent
		if err := dec.Decode(&we); err != nil {
			return ignoreEOF(err)
		}

		switch we.Type {
		case "ERROR":
			return watchError("watch", we.Object, false)
		case "BOOKMARK":
			var hdr jsonMetaHeader
			if err := json.Unmarshal(we.Object, &hdr); err != nil {
				return fmt.Errorf("decode watch json bookmark: %w", err)
			}
			if onBookmark != nil && hdr.Metadata.ResourceVersion != "" {
				if err := onBookmark(hdr.Metadata.ResourceVersion); err != nil {
					return err
				}
			}

		case batch.OpAdded, batch.OpModified, batch.OpDeleted:
			var hdr jsonMetaHeader
			if err := json.Unmarshal(we.Object, &hdr); err != nil {
				return fmt.Errorf("decode watch json object metadata: %w", err)
			}
			if err := onEvent(batch.Event{
				UID:             hdr.Metadata.UID,
				ResourceVersion: hdr.Metadata.ResourceVersion,
				Op:              we.Type,
				ContentType:     batch.ContentTypeJSON,
				Raw:             we.Object,
			}); err != nil {
				return err
			}
		default:
			return fmt.Errorf("unexpected watch event type %q", we.Type)
		}
	}
}
