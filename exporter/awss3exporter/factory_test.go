// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package awss3exporter

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/exporter/exportertest"

	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/awss3exporter/internal/metadata"
)

func TestCreateDefaultConfig(t *testing.T) {
	cfg := createDefaultConfig()
	assert.NotNil(t, cfg, "failed to create default config")
	assert.NoError(t, componenttest.CheckConfigStruct(cfg))
}

func TestCreateMetrics(t *testing.T) {
	cfg := createDefaultConfig()
	exp, err := createMetricsExporter(
		t.Context(),
		exportertest.NewNopSettings(metadata.Type),
		cfg,
	)
	assert.NoError(t, err)
	require.NotNil(t, exp)
}

func TestCreateTraces(t *testing.T) {
	cfg := createDefaultConfig()
	exp, err := createTracesExporter(
		t.Context(),
		exportertest.NewNopSettings(metadata.Type),
		cfg,
	)
	assert.NoError(t, err)
	require.NotNil(t, exp)
}

func TestCreateLogs(t *testing.T) {
	cfg := createDefaultConfig()
	exp, err := createLogsExporter(
		t.Context(),
		exportertest.NewNopSettings(metadata.Type),
		cfg,
	)
	assert.NoError(t, err)
	require.NotNil(t, exp)
}

func TestCreateProfiles(t *testing.T) {
	exp, err := createProfilesExporter(
		t.Context(),
		exportertest.NewNopSettings(metadata.Type),
		createDefaultConfig(),
	)
	require.NoError(t, err)
	assert.True(t, exp.Capabilities().MutatesData)
}

func TestUnsupportedProfilesRouting(t *testing.T) {
	for _, routing := range []ResourceAttrsToS3{{S3Bucket: "bucket"}, {S3Prefix: "prefix"}} {
		cfg := createDefaultConfig().(*Config)
		cfg.ResourceAttrsToS3 = routing
		_, err := createProfilesExporter(t.Context(), exportertest.NewNopSettings(metadata.Type), cfg)
		require.ErrorContains(t, err, "resource_attrs_to_s3 is not supported for profiles")
	}
}

func TestUnsupportedProfilesEncoding(t *testing.T) {
	set := exportertest.NewNopSettings(metadata.Type)
	cfg := createDefaultConfig().(*Config)
	for _, format := range []MarshalerType{SumoIC, Body} {
		cfg.MarshalerName = format
		_, err := createProfilesExporter(t.Context(), set, cfg)
		require.Error(t, err)
	}
	id := component.MustNewID("foo")
	cfg.Encoding = &id
	exp, err := createProfilesExporter(t.Context(), set, cfg)
	require.NoError(t, err)
	require.ErrorContains(t, exp.Start(t.Context(), hostWithExtensions{}), "does not support profiles")
	require.NoError(t, exp.Shutdown(t.Context()))
}

func TestUnsupportedMarshalerOptions(t *testing.T) {
	cfg := createDefaultConfig()
	cfg.(*Config).MarshalerName = SumoIC
	exp, err := createMetricsExporter(
		t.Context(),
		exportertest.NewNopSettings(metadata.Type),
		cfg,
	)
	assert.Error(t, err)
	require.Nil(t, exp)

	exp2, err := createTracesExporter(
		t.Context(),
		exportertest.NewNopSettings(metadata.Type),
		cfg,
	)
	assert.Error(t, err)
	require.Nil(t, exp2)
}
