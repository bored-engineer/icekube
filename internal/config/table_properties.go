package config

import (
	"cmp"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/apache/iceberg-go/table"
)

// positiveProperties are the numeric table properties that writes depend on. Iceberg would
// ignore an invalid value of some of them, and fail every write for others.
var positiveProperties = []string{
	table.WriteTargetFileSizeBytesKey,
	table.WriteDeleteTargetFileSizeBytesKey,
	table.ParquetRowGroupSizeBytesKey,
	table.ParquetRowGroupLimitKey,
	table.ParquetPageSizeBytesKey,
	table.ParquetPageRowLimitKey,
	table.ParquetDictSizeBytesKey,
}

var parquetCodecs = []string{"zstd", "gzip", "snappy", "brotli", "lz4_raw", "uncompressed"}

// compressionLevels are the ranges of the codecs that have levels. Everywhere, -1 stands for
// the default.
var compressionLevels = map[string][2]int{"zstd": {-5, 22}, "gzip": {-3, 9}, "brotli": {0, 11}}

// checkCompressionLevel validates the level in all properties of a table, since the codec
// that it is for may be set elsewhere. Every write would fail with an invalid one.
func checkCompressionLevel(props map[string]string) error {
	value, ok := props[table.ParquetCompressionLevelKey]
	if !ok {
		return nil
	}
	level, err := strconv.Atoi(value)
	if err != nil {
		return fmt.Errorf("tableProperties: invalid %s %q: must be an integer", table.ParquetCompressionLevelKey, value)
	}
	codec := strings.ToLower(cmp.Or(props[table.ParquetCompressionKey], table.ParquetCompressionDefault))
	if limits, ok := compressionLevels[codec]; ok && level != -1 && (level < limits[0] || level > limits[1]) {
		return fmt.Errorf("tableProperties: invalid %s %d: must be between %d and %d for %s",
			table.ParquetCompressionLevelKey, level, limits[0], limits[1], codec)
	}
	return nil
}

// checkTableProperties validates props, and writes whole numbers without an exponent, which
// Helm adds to large ones.
func checkTableProperties(props map[string]string) error {
	for key, value := range props {
		if key == "" || strings.Contains(key, ",") {
			return fmt.Errorf("tableProperties: invalid property name %q", key)
		}
		if strings.HasPrefix(key, "icekube.") || slices.Contains(table.ReservedProperties(), key) {
			return fmt.Errorf("tableProperties: %s cannot be set", key)
		}
		if n, err := strconv.ParseFloat(value, 64); err == nil && strings.ContainsAny(value, "eE") && n == math.Trunc(n) && math.Abs(n) < 1<<53 {
			value = strconv.FormatInt(int64(n), 10)
			props[key] = value
		}
		if slices.Contains(positiveProperties, key) {
			if n, err := strconv.ParseInt(value, 10, 64); err != nil || n <= 0 {
				return fmt.Errorf("tableProperties: invalid %s %q: must be a positive integer", key, value)
			}
		}
		if key == table.ParquetCompressionKey && !slices.Contains(parquetCodecs, strings.ToLower(value)) {
			return fmt.Errorf("tableProperties: invalid %s %q: must be one of %s", key, value, strings.Join(parquetCodecs, ", "))
		}
	}
	return nil
}

// TablePropertiesOf returns the properties to set on a table of icekube.
func (c *Config) TablePropertiesOf(ident table.Identifier) map[string]string {
	props := maps.Clone(c.TableProperties)
	for _, r := range c.Resources {
		if slices.Equal(r.EffectiveTableIdent(c.Catalog.Namespace), ident) && len(r.TableProperties) > 0 {
			if props == nil {
				props = make(map[string]string)
			}
			maps.Copy(props, r.TableProperties)
		}
	}
	return props
}
