package probabilistic

import (
	"testing"
)

func TestProbabilisticStore(t *testing.T) {
	store := NewProbabilisticStore(12345)

	// --- 1. Test Bloom Filter ---
	bloomName := "myBloom"
	bloomParams := map[string]int{
		"type": 1,
		"expected":    100,  		// expected elements
		"false_positive":    1,    	// false positive rate
	}

	if err := store.Create(bloomName, bloomParams); err != nil {
		t.Fatalf("Failed to create Bloom: %v", err)
	}

	// Test adding and querying
	data := []byte("hello")
	if err := store.Add(bloomName, data); err != nil {
		t.Errorf("Failed to add to Bloom: %v", err)
	}

	res, err := store.Query(bloomName, data)
	if err != nil {
		t.Errorf("Failed to query Bloom: %v", err)
	}
	if res == 0 {
		t.Error("Bloom Query expected non-zero (found), got 0")
	}

	// --- 2. Test Count-Min Sketch ---
	cmsName := "myCMS"
	cmsParams := map[string]int{
		"type": 2,
		"epsilon": 1000,  // error bound in PPM
		"delta":   1000,  // probability bound in PPM
	}
	if err := store.Create(cmsName, cmsParams); err != nil {
		t.Fatalf("Failed to create CMS: %v", err)
	}

	store.Add(cmsName, []byte("item1"))
	store.Add(cmsName, []byte("item1"))
	res, _ = store.Query(cmsName, []byte("item1"))
	if res < 2 {
		t.Errorf("CMS expected count at least 2, got %d", res)
	}

	// --- 3. Test HyperLogLog ---
	hllName := "myHLL"
	hllParams := map[string]int{
		"type": 3,
		"p":    14,  // precision
	}
	if err := store.Create(hllName, hllParams); err != nil {
		t.Fatalf("Failed to create HLL: %v", err)
	}

	store.Add(hllName, []byte("user1"))
	store.Add(hllName, []byte("user2"))
	res, _ = store.Query(hllName, nil)
	if res < 1 {
		t.Errorf("HLL expected cardinality > 0, got %d", res)
	}

	// --- 4. Test SimHash ---
	shName := "mySimHash"
	shParams := map[string]int{
		"type": 4,
		"bits": 64,  // hash size
	}
	if err := store.Create(shName, shParams); err != nil {
		t.Fatalf("Failed to create SimHash: %v", err)
	}

	if err := store.Add(shName, []byte("some long text for hashing")); err != nil {
		t.Errorf("SimHash Add failed: %v", err)
	}

	// --- 5. Test Duplicate Error ---
	err = store.Create(bloomName, bloomParams)
	if err == nil {
		t.Error("Expected error when creating duplicate name, got nil")
	}

	// --- 6. Test Delete ---
	if err := store.Delete(bloomName); err != nil {
		t.Errorf("Failed to delete Bloom: %v", err)
	}

	// Ensure it's gone
	_, err = store.Query(bloomName, data)
	if err == nil {
		t.Error("Expected error querying deleted structure, got nil")
	}

	// --- 7. Test Missing Type Error ---
	err = store.Create("fail", map[string]int{"not-type": 0})
	if err == nil {
		t.Error("Expected error for missing type param, got nil")
	}

	// --- 8. Test Unknown Type Error ---
	err = store.Create("unknown", map[string]int{"type": 99})
	if err == nil {
		t.Error("Expected error for unknown type 99, got nil")
	}
}

func TestStoreNotFound(t *testing.T) {
	store := NewProbabilisticStore(42)
	
	err := store.Add("non-existent", []byte("data"))
	if err == nil {
		t.Error("Expected error adding to non-existent store, got nil")
	}

	_, err = store.Query("non-existent", []byte("data"))
	if err == nil {
		t.Error("Expected error querying non-existent store, got nil")
	}

	err = store.Delete("non-existent")
	if err == nil {
		t.Error("Expected error deleting non-existent store, got nil")
	}
}
