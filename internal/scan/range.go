package scan

import "KVengine-NASP/pkg/types"

func Range(records []types.Record, min, max string) []types.Record {
	var result []types.Record
	for _, record := range records {
		if record.Key >= min && record.Key <= max {
			result = append(result, record)
		}
	}
	return result
}
