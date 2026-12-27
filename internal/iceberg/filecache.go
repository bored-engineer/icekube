package icebergstore

import (
	"context"
	"fmt"
	"maps"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"
	"unsafe"

	iceio "github.com/apache/iceberg-go/io"
)

// iceberg-go builds a storage client with new credentials every time it needs one, which
// is at least once per commit. Each of those asks STS, the metadata server or Entra ID for
// a token again. The clients are therefore kept, so that the SDKs can reuse and refresh
// their tokens.
const (
	// Rebuilding now and then picks up changes to key files and the like.
	storageClientLifetime = time.Hour
	// Catalogs that vend credentials give new properties all the time.
	maxStorageClients = 256
)

func init() {
	base := iceio.NewRegistry() // with the factories of iceberg-go
	cache := &storageClients{base: base, clients: make(map[string]storageClient)}
	for _, scheme := range base.Names() {
		if scheme != "" && scheme != "file" {
			iceio.Unregister(scheme)
			iceio.Register(scheme, cache.open)
		}
	}
}

type storageClient struct {
	io      iceio.IO
	created time.Time
}

type storageClients struct {
	base    *iceio.Registry
	mu      sync.Mutex
	clients map[string]storageClient
}

func (c *storageClients) open(ctx context.Context, location *url.URL, props map[string]string) (iceio.IO, error) {
	var key strings.Builder
	fmt.Fprintf(&key, "%q %q %q", location.Scheme, location.User.String(), location.Host)
	for _, name := range slices.Sorted(maps.Keys(props)) {
		fmt.Fprintf(&key, " %q=%q", name, props[name])
	}

	c.mu.Lock()
	cached, ok := c.clients[key.String()]
	c.mu.Unlock()
	if !ok || time.Since(cached.created) >= storageClientLifetime {
		// The credentials outlive this call, so their refreshes must not be canceled with it.
		client, err := c.base.LoadFS(context.WithoutCancel(ctx), props, location.String())
		if err != nil {
			return nil, err
		}
		cached = storageClient{client, time.Now()}
		c.mu.Lock()
		if len(c.clients) >= maxStorageClients {
			clear(c.clients)
		}
		c.clients[key.String()] = cached
		c.mu.Unlock()
	}

	if client, ok := withContext(cached.io, ctx); ok {
		return client, nil
	}
	return c.base.LoadFS(ctx, props, location.String())
}

var contextType = reflect.TypeFor[context.Context]()

// withContext returns a copy of a client of iceberg-go that reads under ctx, sharing the
// connections and credentials. Files opened by a client are read under the context that it
// was created with, which iceberg-go offers no way to change.
func withContext(client iceio.IO, ctx context.Context) (iceio.IO, bool) {
	v := reflect.ValueOf(client)
	if v.Kind() != reflect.Pointer || v.Elem().Kind() != reflect.Struct {
		return nil, false
	}
	clone := reflect.New(v.Elem().Type())
	clone.Elem().Set(v.Elem())
	field := clone.Elem().FieldByName("ctx")
	if !field.IsValid() || field.Type() != contextType {
		return nil, false
	}
	reflect.NewAt(contextType, unsafe.Pointer(field.UnsafeAddr())).Elem().Set(reflect.ValueOf(&ctx).Elem())
	copied, ok := clone.Interface().(iceio.IO)
	return copied, ok
}
