package icebergstore

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"

	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/io/gocloud/azure"
	"github.com/apache/iceberg-go/io/gocloud/gcs"
	s3io "github.com/apache/iceberg-go/io/gocloud/s3"
	"github.com/apache/iceberg-go/utils"
)

// iceberg-go builds a storage client every time it needs one, which is at least once per
// commit, and by default each asks STS, the metadata server or Entra ID for a new token.
// It accepts the credentials of the caller instead, so those are created once and shared,
// for the SDKs to reuse and refresh their tokens. Credentials in the storage properties
// still take precedence over them.
const (
	// Creating them again now and then picks up changes to key files and the like.
	credentialLifetime = time.Hour
	// Catalogs that vend credentials give new properties all the time.
	maxCredentials = 256

	gcsScope = "https://www.googleapis.com/auth/devstorage.read_write"
)

// A withCredentials adds the shared credentials of a cloud to a context.
type withCredentials func(ctx context.Context, props map[string]string) (context.Context, error)

func init() {
	aws, google, entra := awsCredentials(), googleCredentials(), azureCredentials()
	clouds := map[string]withCredentials{
		"s3": aws, "s3a": aws, "s3n": aws,
		"gs": google, "gcs": google,
		"abfs": entra, "abfss": entra, "wasb": entra, "wasbs": entra,
	}
	base := iceio.NewRegistry() // with the factories of iceberg-go
	for _, scheme := range base.Names() {
		with, ok := clouds[scheme]
		if !ok {
			continue
		}
		isS3 := scheme == "s3" || scheme == "s3a" || scheme == "s3n"
		iceio.Unregister(scheme)
		iceio.Register(scheme, func(ctx context.Context, location *url.URL, props map[string]string) (iceio.IO, error) {
			ctx, err := with(ctx, props)
			if err != nil {
				return nil, err
			}
			fs, err := base.LoadFS(ctx, props, location.String())
			if err != nil {
				return nil, err
			}
			if isS3 {
				return wrapDirectS3IO(fs, location.Host), nil
			}
			return fs, nil
		})
	}
}

func awsCredentials() withCredentials {
	var configs shared[*aws.Config]
	// Each S3 client gets connections of its own unless it is given a frozen HTTP client, so
	// every commit would open new ones. Not even new credentials need that.
	var clients shared[aws.HTTPClient]
	return func(ctx context.Context, props map[string]string) (context.Context, error) {
		if utils.GetAWSConfig(ctx) != nil {
			return ctx, nil
		}
		// The properties choose the region, profile and so on.
		config, err := configs.get(propertiesKey(props), func() (*aws.Config, error) {
			config, err := s3io.ParseAWSConfig(context.WithoutCancel(ctx), props)
			if err != nil {
				return nil, err
			}
			client, ok := config.HTTPClient.(*awshttp.BuildableClient)
			if config.HTTPClient == nil {
				client, ok = awshttp.NewBuildableClient(), true
			}
			if ok {
				// Whatever else the client depends on is the same for the whole process.
				key := fmt.Sprintf("%q %q", props[iceio.S3ProxyURI], props[iceio.S3ConnectTimeout])
				config.HTTPClient, err = clients.get(key, func() (aws.HTTPClient, error) {
					return client.WithTransportOptions(func(t *http.Transport) {
						t.MaxIdleConns, t.MaxIdleConnsPerHost = maxIdleConnections, maxIdleConnections
					}).Freeze(), nil
				})
			}
			return config, err
		})
		if err != nil {
			return nil, err
		}
		return utils.WithAWSConfig(ctx, config), nil
	}
}

// Without default credentials, iceberg-go is left to look for them, as the properties may
// have some or turn authentication off, and to report what is missing otherwise.
func googleCredentials() withCredentials {
	var sources shared[oauth2.TokenSource]
	return func(ctx context.Context, _ map[string]string) (context.Context, error) {
		source, err := sources.get("", func() (oauth2.TokenSource, error) {
			// Refreshes use this context, so it must not be canceled with the caller.
			creds, err := google.FindDefaultCredentials(context.WithoutCancel(ctx), gcsScope)
			if err != nil {
				return nil, err
			}
			return oauth2.ReuseTokenSource(nil, creds.TokenSource), nil
		})
		if err != nil {
			return ctx, nil //nolint:nilerr // see above
		}
		return gcs.WithTokenSource(ctx, source), nil
	}
}

func azureCredentials() withCredentials {
	var credentials shared[azcore.TokenCredential]
	options := azureClientOptions()
	return func(ctx context.Context, _ map[string]string) (context.Context, error) {
		ctx = azure.WithClientOptions(ctx, options)
		credential, err := credentials.get("", func() (azcore.TokenCredential, error) {
			return azidentity.NewDefaultAzureCredential(nil)
		})
		if err != nil {
			return ctx, nil //nolint:nilerr // as for Google Cloud
		}
		return azure.WithTokenCredential(ctx, credential), nil
	}
}

// propertiesKey returns a string that is only the same for the same properties.
func propertiesKey(props map[string]string) string {
	var key strings.Builder
	for _, name := range slices.Sorted(maps.Keys(props)) {
		fmt.Fprintf(&key, " %q=%q", name, props[name])
	}
	return key.String()
}

// shared creates a value for each key once in a while, and returns it until then.
type shared[T any] struct {
	mu      sync.Mutex
	entries map[string]entry[T]
}

type entry[T any] struct {
	value   T
	created time.Time
}

func (s *shared[T]) get(key string, create func() (T, error)) (T, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if cached, ok := s.entries[key]; ok && time.Since(cached.created) < credentialLifetime {
		return cached.value, nil
	}
	value, err := create()
	if err != nil {
		return value, err
	}
	if s.entries == nil || len(s.entries) >= maxCredentials {
		s.entries = make(map[string]entry[T])
	}
	s.entries[key] = entry[T]{value, time.Now()}
	return value, nil
}
