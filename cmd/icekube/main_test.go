package main

import (
	"strings"
	"testing"
	"time"

	"github.com/bored-engineer/icekube/internal/config"
)

func TestArchiveCollisionRejectedBeforeCatalogAccess(t *testing.T) {
	for _, suffix := range []string{"_ARCHIVE", "_current"} {
		cfg := &config.Config{Resources: []config.ResourceConfig{{TableName: "pods"}, {TableName: "pods_archive"}}}
		if err := validateCompactTargets(t.Context(), nil, cfg, suffix); err == nil || !strings.Contains(err.Error(), "collides") {
			t.Fatalf("suffix=%q err=%v", suffix, err)
		}
	}
}

func TestCheckCompactFlags(t *testing.T) {
	for name, tc := range map[string]struct {
		extra     []string
		retention time.Duration
		suffix    string
		ok        bool
	}{
		"plain":                     {ok: true},
		"archive":                   {retention: time.Hour, suffix: "_archive", ok: true},
		"archive without retention": {suffix: "_archive"},
		"stray argument":            {extra: []string{"compact"}},
	} {
		if err := checkCompactFlags(tc.extra, tc.retention, tc.suffix); (err == nil) != tc.ok {
			t.Errorf("%s: err=%v", name, err)
		}
	}
}
