package scan

import "KVengine-NASP/pkg/types"

// Page represents a paginated result set
type Page struct {
	Records      []types.Record
	PageNumber   int
	PageSize     int
	TotalPages   int
	TotalRecords int
	HasNext      bool
	HasPrevious  bool
}

// NewPage creates a paginated result from a full record set
func NewPage(allRecords []types.Record, pageNumber, pageSize int) Page {
	totalRecords := len(allRecords)
	totalPages := (totalRecords + pageSize - 1) / pageSize

	if totalPages == 0 {
		totalPages = 1
	}

	// Validate page number
	if pageNumber < 1 {
		pageNumber = 1
	}
	if pageNumber > totalPages {
		pageNumber = totalPages
	}

	// Calculate slice boundaries
	start := (pageNumber - 1) * pageSize
	end := start + pageSize

	// Handle edge cases
	if start >= totalRecords {
		return Page{
			Records:      []types.Record{},
			PageNumber:   pageNumber,
			PageSize:     pageSize,
			TotalPages:   totalPages,
			TotalRecords: totalRecords,
			HasNext:      false,
			HasPrevious:  pageNumber > 1,
		}
	}

	if end > totalRecords {
		end = totalRecords
	}

	return Page{
		Records:      allRecords[start:end],
		PageNumber:   pageNumber,
		PageSize:     pageSize,
		TotalPages:   totalPages,
		TotalRecords: totalRecords,
		HasNext:      pageNumber < totalPages,
		HasPrevious:  pageNumber > 1,
	}
}

// IsEmpty returns true if the page has no records
func (p Page) IsEmpty() bool {
	return len(p.Records) == 0
}

// Count returns the number of records in this page
func (p Page) Count() int {
	return len(p.Records)
}
