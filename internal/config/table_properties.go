package config

import (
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

// checkTableProperties validates props, and writes whole numbers without an exponent, which
// Helm adds to large ones.
func checkTableProperties(props map[string]string) error {
	for key, value := range props {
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
