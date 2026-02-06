package scan

import (
	"KVengine-NASP/pkg/types"
	"strings"
)

func Prefix(records []types.Record, prefix string) []types.Record {
	var result []types.Record

	for _, record := range records {
		if strings.HasPrefix(record.Key, prefix) {
			result = append(result, record)
		}
	}

	return result
}
