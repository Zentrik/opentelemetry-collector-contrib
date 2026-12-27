// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package awss3exporter

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
	"go.opentelemetry.io/collector/exporter/exportertest"
	"go.opentelemetry.io/collector/exporter/xexporter"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pprofile"
	"go.opentelemetry.io/collector/pdata/testdata"

	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/awss3exporter/internal/metadata"
)

// s3Upload is one PutObject request received by the fake S3 endpoint.
type s3Upload struct {
	bucket string
	key    string
	body   string
}

// newFakeS3 starts a path-style S3 endpoint that records every PutObject.
func newFakeS3(t *testing.T) (*httptest.Server, func() []s3Upload) {
	t.Helper()
	var mu sync.Mutex
	var uploads []s3Upload
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			body, err := io.ReadAll(r.Body)
			assert.NoError(t, err)
			bucket, key, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
			mu.Lock()
			uploads = append(uploads, s3Upload{bucket: bucket, key: key, body: string(body)})
			mu.Unlock()
			w.Header().Set("ETag", `"test"`)
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)
	return server, func() []s3Upload {
		mu.Lock()
		defer mu.Unlock()
		return append([]s3Upload(nil), uploads...)
	}
}

func newBatchTestConfig(endpoint string) *Config {
	cfg := createDefaultConfig().(*Config)
	cfg.S3Uploader.Endpoint = endpoint
	cfg.S3Uploader.S3Bucket = "default-bucket"
	cfg.S3Uploader.S3ForcePathStyle = true
	cfg.S3Uploader.DisableSSL = true
	cfg.S3Uploader.AccessKey = "access"
	cfg.S3Uploader.SecretKey = "secret"
	cfg.S3Uploader.S3PartitionFormat = ""
	cfg.MarshalerName = Body
	return cfg
}

func enableQueueBatching(cfg *Config) {
	// Batches are only flushed on shutdown, so every request that reaches the
	// queue can be merged with the others.
	cfg.QueueSettings.Get().Batch = configoptional.Some(exporterhelper.BatchConfig{
		FlushTimeout: time.Minute,
		Sizer:        exporterhelper.RequestSizerTypeItems,
		MinSize:      1000,
		Partition:    exporterhelper.NewDefaultPartitionConfig(),
	})
}

// logsWithResources returns one resource per entry, each with a single log
// record whose body is the entry's value.
func logsWithResources(attrKey string, values ...string) plog.Logs {
	ld := plog.NewLogs()
	for _, v := range values {
		rl := ld.ResourceLogs().AppendEmpty()
		rl.Resource().Attributes().PutStr(attrKey, v)
		rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("log-from-" + v)
	}
	return ld
}

func exportLogs(t *testing.T, cfg *Config, ld plog.Logs) {
	t.Helper()
	exp, err := NewFactory().CreateLogs(t.Context(), exportertest.NewNopSettings(metadata.Type), cfg)
	require.NoError(t, err)
	require.NoError(t, exp.Start(t.Context(), componenttest.NewNopHost()))
	require.NoError(t, exp.ConsumeLogs(t.Context(), ld))
	// Shutdown flushes the queue and any pending batch.
	require.NoError(t, exp.Shutdown(t.Context()))
}

func TestProfilesRoundTrip(t *testing.T) {
	for format, decoder := range map[MarshalerType]pprofile.Unmarshaler{
		OtlpProtobuf: &pprofile.ProtoUnmarshaler{},
		OtlpJSON:     &pprofile.JSONUnmarshaler{},
	} {
		t.Run(string(format), func(t *testing.T) {
			server, uploads := newFakeS3(t)
			cfg := newBatchTestConfig(server.URL)
			cfg.MarshalerName = format
			cfg.S3Uploader.Compression = "zstd"
			cfg.ResourceAttrsToS3.S3Prefix = "s3.prefix"
			enableQueueBatching(cfg)

			pd := testdata.GenerateProfiles(1)
			rps := pd.ResourceProfiles()
			rps.At(0).CopyTo(rps.AppendEmpty())
			rps.At(0).Resource().Attributes().PutStr("s3.prefix", "a")
			rps.At(1).Resource().Attributes().PutStr("s3.prefix", "b")

			exp, err := NewFactory().(xexporter.Factory).CreateProfiles(t.Context(), exportertest.NewNopSettings(metadata.Type), cfg)
			require.NoError(t, err)
			require.NoError(t, exp.Start(t.Context(), componenttest.NewNopHost()))
			require.NoError(t, exp.ConsumeProfiles(t.Context(), pd))
			require.NoError(t, exp.Shutdown(t.Context()))

			got := uploads()
			require.Len(t, got, 2)
			z, err := zstd.NewReader(nil)
			require.NoError(t, err)
			defer z.Close()
			var prefixes []string
			for _, obj := range got {
				buf, err := z.DecodeAll([]byte(obj.body), nil)
				require.NoError(t, err)
				data, err := decoder.UnmarshalProfiles(buf)
				require.NoError(t, err)
				require.Equal(t, 1, data.SampleCount())
				require.Equal(t, 2, data.Dictionary().StackTable().Len())
				prefix, ok := data.ResourceProfiles().At(0).Resource().Attributes().Get("s3.prefix")
				require.True(t, ok)
				assert.True(t, strings.HasPrefix(obj.key, prefix.Str()+"/profiles_"), "unexpected key %q for prefix %q", obj.key, prefix.Str())
				prefixes = append(prefixes, prefix.Str())
			}
			assert.ElementsMatch(t, []string{"a", "b"}, prefixes)
		})
	}
}

func TestResourceAttrsToS3PrefixWithQueueBatching(t *testing.T) {
	server, uploads := newFakeS3(t)
	cfg := newBatchTestConfig(server.URL)
	cfg.ResourceAttrsToS3.S3Prefix = "s3.prefix"
	enableQueueBatching(cfg)

	exportLogs(t, cfg, logsWithResources("s3.prefix", "prefix-a", "prefix-b"))

	got := uploads()
	require.Len(t, got, 2, "each prefix must be uploaded as its own object")
	for _, u := range got {
		prefix, _, _ := strings.Cut(u.key, "/")
		other := map[string]string{"prefix-a": "prefix-b", "prefix-b": "prefix-a"}[prefix]
		require.NotEmpty(t, other, "unexpected key %q", u.key)
		assert.Contains(t, u.body, "log-from-"+prefix, "key %q", u.key)
		assert.NotContains(t, u.body, "log-from-"+other, "key %q holds another prefix's logs", u.key)
	}
}

func TestResourceAttrsToS3BucketWithMixedResources(t *testing.T) {
	server, uploads := newFakeS3(t)
	cfg := newBatchTestConfig(server.URL)
	cfg.ResourceAttrsToS3.S3Bucket = "s3.bucket"

	exportLogs(t, cfg, logsWithResources("s3.bucket", "bucket-a", "bucket-b"))

	got := uploads()
	require.Len(t, got, 2, "each bucket must receive its own object")
	for _, u := range got {
		assert.Contains(t, u.body, "log-from-"+u.bucket, "bucket %q", u.bucket)
	}
}

func TestResourceAttrsToS3PrefixWithoutQueueBatching(t *testing.T) {
	server, uploads := newFakeS3(t)
	cfg := newBatchTestConfig(server.URL)
	cfg.ResourceAttrsToS3.S3Prefix = "s3.prefix"

	exportLogs(t, cfg, logsWithResources("s3.prefix", "prefix-a", "prefix-b"))

	got := uploads()
	require.Len(t, got, 2)
	for _, u := range got {
		prefix, _, _ := strings.Cut(u.key, "/")
		assert.Contains(t, u.body, "log-from-"+prefix, "key %q", u.key)
	}
}

func TestS3QueueSettingsPartitionKeys(t *testing.T) {
	t.Run("no routing attributes leaves the queue unchanged", func(t *testing.T) {
		cfg := createDefaultConfig().(*Config)
		enableQueueBatching(cfg)
		qs := s3QueueSettings(cfg)
		assert.Empty(t, qs.Get().Batch.Get().Partition.MetadataKeys)
	})

	t.Run("batching disabled leaves the queue unchanged", func(t *testing.T) {
		cfg := createDefaultConfig().(*Config)
		cfg.ResourceAttrsToS3.S3Prefix = "s3.prefix"
		qs := s3QueueSettings(cfg)
		assert.False(t, qs.Get().Batch.HasValue())
	})

	t.Run("routing attributes are added once, keeping user keys", func(t *testing.T) {
		cfg := createDefaultConfig().(*Config)
		cfg.ResourceAttrsToS3.S3Bucket = "s3.bucket"
		cfg.ResourceAttrsToS3.S3Prefix = "s3.prefix"
		enableQueueBatching(cfg)
		cfg.QueueSettings.Get().Batch.Get().Partition.MetadataKeys = []string{"tenant", "s3.prefix"}

		qs := s3QueueSettings(cfg)
		got := qs.Get().Batch.Get().Partition.MetadataKeys
		assert.Equal(t, []string{"tenant", "s3.prefix", "s3.bucket"}, got)
		// The user's config is not modified.
		assert.Equal(t, []string{"tenant", "s3.prefix"}, cfg.QueueSettings.Get().Batch.Get().Partition.MetadataKeys)
	})
}

func TestResourceAttrsToS3SameValueUnderDifferentKeys(t *testing.T) {
	for _, batching := range []bool{false, true} {
		t.Run(map[bool]string{false: "without queue batching", true: "with queue batching"}[batching], func(t *testing.T) {
			server, uploads := newFakeS3(t)
			cfg := newBatchTestConfig(server.URL)
			cfg.ResourceAttrsToS3.S3Bucket = "s3.bucket"
			cfg.ResourceAttrsToS3.S3Prefix = "s3.prefix"
			if batching {
				enableQueueBatching(cfg)
			}

			// One resource sets only the bucket, the other only the prefix, both
			// to the same value. They must not be grouped into one upload.
			ld := plog.NewLogs()
			bucketOnly := ld.ResourceLogs().AppendEmpty()
			bucketOnly.Resource().Attributes().PutStr("s3.bucket", "shared")
			bucketOnly.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("log-bucket-only")
			prefixOnly := ld.ResourceLogs().AppendEmpty()
			prefixOnly.Resource().Attributes().PutStr("s3.prefix", "shared")
			prefixOnly.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("log-prefix-only")

			exportLogs(t, cfg, ld)

			got := uploads()
			require.Len(t, got, 2, "each resource must be uploaded as its own object")
			byBucket := map[string]s3Upload{}
			for _, u := range got {
				byBucket[u.bucket] = u
			}
			require.Contains(t, byBucket, "shared")
			require.Contains(t, byBucket, "default-bucket")
			assert.Equal(t, "log-bucket-only", strings.TrimSpace(byBucket["shared"].body))
			assert.Equal(t, "log-prefix-only", strings.TrimSpace(byBucket["default-bucket"].body))
			assert.True(t, strings.HasPrefix(byBucket["default-bucket"].key, "shared/"), "key %q", byBucket["default-bucket"].key)
		})
	}
}

func TestResourceAttrsToS3NonStringPrefix(t *testing.T) {
	for _, batching := range []bool{false, true} {
		t.Run(map[bool]string{false: "without queue batching", true: "with queue batching"}[batching], func(t *testing.T) {
			server, uploads := newFakeS3(t)
			cfg := newBatchTestConfig(server.URL)
			cfg.ResourceAttrsToS3.S3Prefix = "s3.prefix"
			if batching {
				enableQueueBatching(cfg)
			}

			// Int prefixes must be routed by their value, like the upload does.
			ld := plog.NewLogs()
			for _, v := range []int64{1, 2} {
				rl := ld.ResourceLogs().AppendEmpty()
				rl.Resource().Attributes().PutInt("s3.prefix", v)
				rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("log-from-" + strconv.FormatInt(v, 10))
			}

			exportLogs(t, cfg, ld)

			got := uploads()
			require.Len(t, got, 2, "each prefix must be uploaded as its own object")
			for _, u := range got {
				prefix, _, _ := strings.Cut(u.key, "/")
				assert.Equal(t, "log-from-"+prefix, strings.TrimSpace(u.body), "key %q", u.key)
			}
		})
	}
}
