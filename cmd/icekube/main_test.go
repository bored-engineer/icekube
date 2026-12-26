package main

import (
	"strings"
	"testing"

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
