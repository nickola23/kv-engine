// cmd/kv/main.go
package main

import (
	"KVengine-NASP/internal/engine"
	"KVengine-NASP/pkg/types"
	"bufio"
	"encoding/hex"
	"fmt"
	"os"
	"strconv"
	"strings"
)

func main() {
	// Print welcome banner
	printBanner()

	// Get config path from command line or use default
	configPath := "../../config.json"
	if len(os.Args) > 1 {
		configPath = os.Args[1]
	}

	// Initialize the engine
	fmt.Printf("Initializing KV Engine with config: %s\n", configPath)
	kvEngine, err := engine.NewEngine(configPath)
	if err != nil {
		fmt.Printf("Error initializing engine: %v\n", err)
		os.Exit(1)
	}
	defer func() {
		if err := kvEngine.Close(); err != nil {
			fmt.Printf("Error closing engine: %v\n", err)
		}
	}()

	fmt.Println("KV Engine initialized successfully!")
	fmt.Println("Type 'help' to see available commands")
	fmt.Println()

	// Start REPL
	reader := bufio.NewReader(os.Stdin)
	for {
		fmt.Print("kvengine> ")
		input, err := reader.ReadString('\n')
		if err != nil {
			fmt.Printf("Error reading input: %v\n", err)
			continue
		}

		input = strings.TrimSpace(input)
		if input == "" {
			continue
		}

		// Parse and execute command
		if err := executeCommand(kvEngine, input); err != nil {
			// Check if it's an exit command
			if err.Error() == "exit" {
				fmt.Println("Goodbye!")
				return
			}
			
			if engineErr, ok := err.(*types.EngineError); ok {
				fmt.Printf("--- Engine Error Details ---\n")
				fmt.Printf("Code:       %v\n", engineErr.Code)
				fmt.Printf("Operation: %s\n", engineErr.Op)
				if engineErr.Err != nil {
					fmt.Printf("Original Error: %v\n", engineErr.Err)
				} else {
					fmt.Printf("Original Error: <nil>\n")
				}
			} else {
				// U slučaju da je bačena neka obična greška koja nije EngineError
				fmt.Printf("Unknown error: %v\n", err)
			}
		}
		fmt.Println()
	}
}

func printBanner() {
	banner := `
╔══════════════════════════════════════════════╗
║     Key-Value Storage Engine (NASP 2026)     ║
║                                              ║
║      Advanced Algorithms & Data Structures   ║
╚══════════════════════════════════════════════╝
`
	fmt.Println(banner)
}

func executeCommand(kvEngine *engine.KVEngine, input string) error {
	parts := strings.Fields(input)
	if len(parts) == 0 {
		return nil
	}

	command := strings.ToLower(parts[0])

	switch command {
	case "help", "?":
		printHelp()

	case "exit", "quit", "q":
		return fmt.Errorf("exit")

	// ========== BASIC OPERATIONS ==========
	case "put":
		return handlePut(kvEngine, parts)

	case "get":
		return handleGet(kvEngine, parts)

	case "delete", "del":
		return handleDelete(kvEngine, parts)

	// ========== SCAN OPERATIONS ==========
	case "prefix_scan", "pscan":
		return handlePrefixScan(kvEngine, parts)

	case "range_scan", "rscan":
		return handleRangeScan(kvEngine, parts)

	// ========== ITERATOR OPERATIONS ==========
	case "prefix_iterate", "piter":
		return handlePrefixIterate(kvEngine, parts)

	case "range_iterate", "riter":
		return handleRangeIterate(kvEngine, parts)

	// ========== BATCH OPERATIONS ==========
	case "batch_write", "bwrite":
		return handleBatchWrite(kvEngine, parts)

	case "delete_range", "delrange":
		return handleDeleteRange(kvEngine, parts)

	// ========== PROBABILISTIC STRUCTURES ==========
	case "bloom_create":
		return handleBloomCreate(kvEngine, parts)

	case "bloom_add":
		return handleBloomAdd(kvEngine, parts)

	case "bloom_check":
		return handleBloomCheck(kvEngine, parts)

	case "bloom_delete":
		return handleBloomDelete(kvEngine, parts)

	case "cms_create":
		return handleCMSCreate(kvEngine, parts)

	case "cms_add":
		return handleCMSAdd(kvEngine, parts)

	case "cms_query":
		return handleCMSQuery(kvEngine, parts)

	case "cms_delete":
		return handleCMSDelete(kvEngine, parts)

	case "hll_create":
		return handleHLLCreate(kvEngine, parts)

	case "hll_add":
		return handleHLLAdd(kvEngine, parts)

	case "hll_cardinality", "hll_count":
		return handleHLLCardinality(kvEngine, parts)

	case "hll_delete":
		return handleHLLDelete(kvEngine, parts)

	case "simhash_store":
		return handleSimHashStore(kvEngine, parts)

	case "simhash_distance":
		return handleSimHashDistance(kvEngine, parts)

	// ========== SYSTEM OPERATIONS ==========
	case "stats":
		return handleStats(kvEngine, parts)

	case "sync":
		return handleSync(kvEngine, parts)

	case "flush":
		return handleFlush(kvEngine, parts)

	case "compact":
		return handleCompact(kvEngine, parts)

	case "clear":
		clearScreen()

	default:
		return fmt.Errorf("unknown command: %s. Type 'help' for available commands", command)
	}

	return nil
}

func printHelp() {
	help := `
Available Commands:

BASIC OPERATIONS:
  put <key> <value>              Add or update a key-value pair
  put <key> <value> <ttl>        Add with TTL (time-to-live in seconds)
  get <key>                      Retrieve value for a key
  delete <key>                   Delete a key
  
SCAN OPERATIONS:
  prefix_scan <prefix> [page] [size]     Scan keys with prefix (paginated)
  range_scan <min> <max> [page] [size]   Scan keys in range (paginated)
  
ITERATOR OPERATIONS:
  prefix_iterate <prefix>        Create iterator for prefix scan
  range_iterate <min> <max>      Create iterator for range scan
  (Use 'next' to get next item, 'stop' to close iterator)
  
BATCH OPERATIONS:
  batch_write                    Start batch write mode
  delete_range <min> <max>       Delete all keys in range
  
PROBABILISTIC STRUCTURES:
  Bloom Filter:
    bloom_create <n> <expectedSize> <falsePPM>
    bloom_add <n> <element>
    bloom_check <n> <element>
    bloom_delete <n>
  
  Count-Min Sketch:
    cms_create <n> <epsilon> <delta>
    cms_add <n> <element>
    cms_query <n> <element>
    cms_delete <n>
  
  HyperLogLog:
    hll_create <n> <precision>
    hll_add <n> <element>
    hll_cardinality <n>
    hll_delete <n>
  
  SimHash:
    simhash_store <n> <text>
    simhash_distance <name1> <name2>

SYSTEM:
  stats                          Show system statistics
  sync                           Force WAL sync to disk
  flush                          Force memtable flush
  compact                        Trigger compaction
  clear                          Clear screen
  help                           Show this help message
  exit                           Exit the application

TIPS:
  - Values can be entered as strings or hex (prefix with 0x)
  - Use quotes for values with spaces: put "my key" "my value"
  - Page and size are optional (defaults: page=1, size=100)
`
	fmt.Println(help)
}

// ========== BASIC OPERATIONS HANDLERS ==========

func handlePut(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 3 {
		return fmt.Errorf("usage: put <key> <value> [ttl_seconds]")
	}

	key := parts[1]
	value := []byte(parts[2])

	// Check if value is hex encoded
	if strings.HasPrefix(parts[2], "0x") {
		hexValue, err := hex.DecodeString(parts[2][2:])
		if err != nil {
			return fmt.Errorf("invalid hex value: %w", err)
		}
		value = hexValue
	}

	// Check for TTL parameter
	var err error
	if len(parts) >= 4 {
		ttlSeconds, parseErr := strconv.ParseInt(parts[3], 10, 64)
		if parseErr != nil {
			return fmt.Errorf("invalid TTL value: %w", parseErr)
		}
		if ttlSeconds <= 0 {
			return fmt.Errorf("TTL must be positive")
		}
		ttlNanos := ttlSeconds * 1000000000 // Convert to nanoseconds
		err = kvEngine.PutWithTTL(key, value, ttlNanos)
		
		if err == nil {
			fmt.Printf("✓ Successfully stored key '%s' (expires in %d seconds)\n", key, ttlSeconds)
		}
	} else {
		err = kvEngine.Put(key, value)
		
		if err == nil {
			fmt.Printf("✓ Successfully stored key '%s'\n", key)
		}
	}

	return err
}

func handleGet(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 2 {
		return fmt.Errorf("usage: get <key>")
	}

	key := parts[1]
	value, err := kvEngine.Get(key)
	if err != nil {
		return err
	}

	// Try to print as string, but show hex if contains non-printable chars
	fmt.Printf("Key: %s\n", key)
	if isPrintable(value) {
		fmt.Printf("Value: %s\n", string(value))
	} else {
		fmt.Printf("Value (hex): 0x%s\n", hex.EncodeToString(value))
	}
	fmt.Printf("Size: %d bytes\n", len(value))

	return nil
}

func handleDelete(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 2 {
		return fmt.Errorf("usage: delete <key>")
	}

	key := parts[1]
	err := kvEngine.Delete(key)
	
	if err != nil {
		// For key not found, just show info (not an error)
		if isErrorCode(err, types.ErrKeyNotFound) {
			fmt.Printf("ℹ Key '%s' does not exist\n", key)
			return nil
		}
		return err
	}

	fmt.Printf("✓ Successfully deleted key '%s'\n", key)
	return nil
}

// ========== SCAN OPERATIONS HANDLERS ==========

func handlePrefixScan(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 2 {
		return fmt.Errorf("usage: prefix_scan <prefix> [page] [pageSize]")
	}

	prefix := parts[1]
	page := 1
	pageSize := 100

	if len(parts) >= 3 {
		var err error
		page, err = strconv.Atoi(parts[2])
		if err != nil || page < 1 {
			return fmt.Errorf("invalid page number (must be >= 1)")
		}
	}

	if len(parts) >= 4 {
		var err error
		pageSize, err = strconv.Atoi(parts[3])
		if err != nil || pageSize < 1 {
			return fmt.Errorf("invalid page size (must be >= 1)")
		}
		if pageSize > 10000 {
			return fmt.Errorf("page size too large (max: 10000)")
		}
	}

	results, err := kvEngine.PrefixScan(prefix, page, pageSize)
	if err != nil {
		// Key not found is OK for scans
		if isErrorCode(err, types.ErrKeyNotFound) {
			fmt.Printf("No keys found with prefix '%s'\n", prefix)
			return nil
		}
		return err
	}

	fmt.Printf("Prefix Scan Results (prefix='%s', page=%d, size=%d):\n", prefix, page, pageSize)
	fmt.Println(strings.Repeat("-", 60))
	
	if len(results) == 0 {
		fmt.Println("No results found")
		return nil
	}

	for i, record := range results {
		valueStr := formatValue(record.Value)
		fmt.Printf("%3d. Key: %-30s Value: %s\n", i+1, record.Key, valueStr)
	}
	fmt.Printf("\nTotal: %d results\n", len(results))

	return nil
}

func handleRangeScan(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 3 {
		return fmt.Errorf("usage: range_scan <min_key> <max_key> [page] [pageSize]")
	}

	minKey := parts[1]
	maxKey := parts[2]
	page := 1
	pageSize := 100

	if len(parts) >= 4 {
		var err error
		page, err = strconv.Atoi(parts[3])
		if err != nil || page < 1 {
			return fmt.Errorf("invalid page number")
		}
	}

	if len(parts) >= 5 {
		var err error
		pageSize, err = strconv.Atoi(parts[4])
		if err != nil || pageSize < 1 {
			return fmt.Errorf("invalid page size")
		}
	}

	results, err := kvEngine.RangeScan(minKey, maxKey, page, pageSize)
	if err != nil {
		return fmt.Errorf("range scan failed: %w", err)
	}

	fmt.Printf("Range Scan Results (range=['%s', '%s'], page=%d, size=%d):\n", minKey, maxKey, page, pageSize)
	fmt.Println(strings.Repeat("-", 60))
	
	if len(results) == 0 {
		fmt.Println("No results found")
		return nil
	}

	for i, record := range results {
		valueStr := formatValue(record.Value)
		fmt.Printf("%3d. Key: %-30s Value: %s\n", i+1, record.Key, valueStr)
	}
	fmt.Printf("\nTotal: %d results\n", len(results))

	return nil
}

// ========== ITERATOR OPERATIONS HANDLERS ==========

func handlePrefixIterate(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 2 {
		return fmt.Errorf("usage: prefix_iterate <prefix>")
	}

	prefix := parts[1]
	iter, err := kvEngine.PrefixIterate(prefix)
	if err != nil {
		return fmt.Errorf("failed to create iterator: %w", err)
	}

	fmt.Printf("Iterator created for prefix '%s'\n", prefix)
	fmt.Println("Commands: 'next' to get next item, 'stop' to close iterator")
	fmt.Println(strings.Repeat("-", 60))

	reader := bufio.NewReader(os.Stdin)
	count := 0

	for {
		fmt.Print("iterator> ")
		input, err := reader.ReadString('\n')
		if err != nil {
			fmt.Printf("Error reading input: %v\n", err)
			continue
		}

		input = strings.TrimSpace(input)
		
		switch strings.ToLower(input) {
		case "next", "n":
			record, err := iter.Next()
			if err != nil {
				fmt.Println("✓ End of iteration reached")
				iter.Stop()
				return nil
			}
			count++
			valueStr := formatValue(record.Value)
			fmt.Printf("%3d. Key: %-30s Value: %s\n", count, record.Key, valueStr)

		case "stop", "s", "exit", "quit":
			iter.Stop()
			fmt.Printf("✓ Iterator closed. Total items retrieved: %d\n", count)
			return nil

		case "help", "?":
			fmt.Println("  next/n  - Get next item")
			fmt.Println("  stop/s  - Close iterator and return")
			fmt.Println("  help/?  - Show this help")

		default:
			fmt.Println("Unknown command. Type 'help' for available commands")
		}
	}
}

func handleRangeIterate(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 3 {
		return fmt.Errorf("usage: range_iterate <min_key> <max_key>")
	}

	minKey := parts[1]
	maxKey := parts[2]
	
	iter, err := kvEngine.RangeIterate(minKey, maxKey)
	if err != nil {
		return fmt.Errorf("failed to create iterator: %w", err)
	}

	fmt.Printf("Iterator created for range ['%s', '%s']\n", minKey, maxKey)
	fmt.Println("Commands: 'next' to get next item, 'stop' to close iterator")
	fmt.Println(strings.Repeat("-", 60))

	reader := bufio.NewReader(os.Stdin)
	count := 0

	for {
		fmt.Print("iterator> ")
		input, err := reader.ReadString('\n')
		if err != nil {
			fmt.Printf("Error reading input: %v\n", err)
			continue
		}

		input = strings.TrimSpace(input)
		
		switch strings.ToLower(input) {
		case "next", "n":
			record, err := iter.Next()
			if err != nil {
				fmt.Println("✓ End of iteration reached")
				iter.Stop()
				return nil
			}
			count++
			valueStr := formatValue(record.Value)
			fmt.Printf("%3d. Key: %-30s Value: %s\n", count, record.Key, valueStr)

		case "stop", "s", "exit", "quit":
			iter.Stop()
			fmt.Printf("✓ Iterator closed. Total items retrieved: %d\n", count)
			return nil

		case "help", "?":
			fmt.Println("  next/n  - Get next item")
			fmt.Println("  stop/s  - Close iterator and return")
			fmt.Println("  help/?  - Show this help")

		default:
			fmt.Println("Unknown command. Type 'help' for available commands")
		}
	}
}

// ========== BATCH OPERATIONS HANDLERS ==========

func handleBatchWrite(kvEngine *engine.KVEngine, parts []string) error {
	fmt.Println("Entering batch write mode")
	fmt.Println("Enter key-value pairs (one per line): <key> <value>")
	fmt.Println("Type 'commit' to save all changes, 'abort' to cancel")
	fmt.Println(strings.Repeat("-", 60))

	reader := bufio.NewReader(os.Stdin)
	var records []types.Record

	for {
		fmt.Print("batch> ")
		input, err := reader.ReadString('\n')
		if err != nil {
			fmt.Printf("Error reading input: %v\n", err)
			continue
		}

		input = strings.TrimSpace(input)
		
		switch strings.ToLower(input) {
		case "commit":
			// Execute all operations
			if len(records) == 0 {
				fmt.Println("No operations to commit")
				return nil
			}
			
			fmt.Printf("Committing %d operations...\n", len(records))
			
			if err := kvEngine.BatchWrite(records); err != nil {
				return err
			}
			
			fmt.Printf("✓ Successfully committed %d operations\n", len(records))
			return nil

		case "abort", "cancel":
			fmt.Println("✗ Batch write aborted")
			return nil

		case "list":
			if len(records) == 0 {
				fmt.Println("No operations queued")
			} else {
				fmt.Printf("Queued operations (%d):\n", len(records))
				for i, rec := range records {
					fmt.Printf("  %d. %s = %s\n", i+1, rec.Key, formatValue(rec.Value))
				}
			}
			continue

		case "help", "?":
			fmt.Println("  <key> <value>  - Add operation to batch")
			fmt.Println("  list           - Show queued operations")
			fmt.Println("  commit         - Execute all operations")
			fmt.Println("  abort          - Cancel batch write")
			fmt.Println("  help/?         - Show this help")
			continue

		default:
			// Parse key-value pair
			batchParts := strings.Fields(input)
			if len(batchParts) < 2 {
				fmt.Println("Invalid format. Use: <key> <value>")
				continue
			}
			
			key := batchParts[0]
			value := []byte(batchParts[1])
			
			// Create record
			record := types.Record{
				Key:       key,
				Value:     value,
				Tombstone: false,
				Timestamp: 0, // Will be set by engine
				TTL:       0,
			}
			
			records = append(records, record)
			
			fmt.Printf("  ✓ Queued: %s = %s (total: %d)\n", key, formatValue(value), len(records))
		}
	}
}

func handleDeleteRange(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 3 {
		return fmt.Errorf("usage: delete_range <min_key> <max_key>")
	}

	minKey := parts[1]
	maxKey := parts[2]

	// Confirm deletion
	fmt.Printf("⚠ WARNING: This will delete all keys in range ['%s', '%s']\n", minKey, maxKey)
	fmt.Print("Type 'yes' to confirm: ")
	
	reader := bufio.NewReader(os.Stdin)
	response, _ := reader.ReadString('\n')
	response = strings.TrimSpace(strings.ToLower(response))
	
	if response != "yes" {
		fmt.Println("✗ Deletion cancelled")
		return nil
	}

	if err := kvEngine.DeleteRange(minKey, maxKey); err != nil {
		return fmt.Errorf("delete range failed: %w", err)
	}

	fmt.Println("✓ Range deletion completed successfully")
	return nil
}

// ========== PROBABILISTIC STRUCTURES HANDLERS ==========
// Note: These handlers create the structures using simple parameters
// The actual params structures are internal to the probabilistic package

func handleBloomCreate(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 4 {
		return fmt.Errorf("usage: bloom_create <n> <expectedSize> <falsePositivePPM>")
	}

	name := parts[1]
	expectedSize, err := strconv.Atoi(parts[2])
	if err != nil || expectedSize <= 0 {
		return fmt.Errorf("invalid expected size: %w", err)
	}

	// False positive rate in parts per million (PPM)
	// For example: 10000 = 1% false positive rate
	fpPPM, err := strconv.Atoi(parts[3])
	if err != nil || fpPPM <= 0 {
		return fmt.Errorf("invalid false positive PPM (parts per million)")
	}

	// Create bloom filter using map[string]int
	// type: 1 = bloom
	// expected: expected number of elements
	// false_positive: false positive rate in PPM
	params := map[string]int{
		"type":           1,
		"expected":       expectedSize,
		"false_positive": fpPPM,
	}

	if err := kvEngine.CreateProbabilisticStructure(name, params); err != nil {
		return fmt.Errorf("failed to create bloom filter: %w", err)
	}

	fmt.Printf("✓ Bloom filter '%s' created (expected=%d, fp_ppm=%d)\n", name, expectedSize, fpPPM)
	return nil
}

func handleBloomAdd(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 3 {
		return fmt.Errorf("usage: bloom_add <n> <element>")
	}

	name := parts[1]
	element := []byte(parts[2])

	if err := kvEngine.AddToProbabilisticStructure(name, element); err != nil {
		return fmt.Errorf("failed to add to bloom filter: %w", err)
	}

	fmt.Printf("✓ Added '%s' to bloom filter '%s'\n", string(element), name)
	return nil
}

func handleBloomCheck(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 3 {
		return fmt.Errorf("usage: bloom_check <n> <element>")
	}

	name := parts[1]
	element := []byte(parts[2])

	result, err := kvEngine.QueryProbabilisticStructure(name, element)
	if err != nil {
		return err
	}

	if result == 1 {
		fmt.Printf("✓ Element '%s' MIGHT be in the set\n", string(element))
	} else {
		fmt.Printf("✗ Element '%s' is DEFINITELY NOT in the set\n", string(element))
	}

	return nil
}

func handleBloomDelete(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 2 {
		return fmt.Errorf("usage: bloom_delete <n>")
	}

	name := parts[1]

	if err := kvEngine.DeleteProbabilisticStructure(name); err != nil {
		return fmt.Errorf("failed to delete bloom filter: %w", err)
	}

	fmt.Printf("✓ Bloom filter '%s' deleted\n", name)
	return nil
}

func handleCMSCreate(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 4 {
		return fmt.Errorf("usage: cms_create <n> <epsilon> <delta>")
	}

	name := parts[1]
	epsilon, err := strconv.Atoi(parts[2])
	if err != nil || epsilon <= 0 {
		return fmt.Errorf("invalid epsilon: %w", err)
	}

	delta, err := strconv.Atoi(parts[3])
	if err != nil || delta <= 0 {
		return fmt.Errorf("invalid delta: %w", err)
	}

	// Create CMS using map[string]int
	// type: 2 = CMS
	// epsilon: error parameter (width related)
	// delta: confidence parameter (depth related)
	params := map[string]int{
		"type":    2,
		"epsilon": epsilon,
		"delta":   delta,
	}

	if err := kvEngine.CreateProbabilisticStructure(name, params); err != nil {
		return fmt.Errorf("failed to create count-min sketch: %w", err)
	}

	fmt.Printf("✓ Count-Min Sketch '%s' created (epsilon=%d, delta=%d)\n", name, epsilon, delta)
	return nil
}

func handleCMSAdd(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 3 {
		return fmt.Errorf("usage: cms_add <n> <element>")
	}

	name := parts[1]
	element := []byte(parts[2])

	if err := kvEngine.AddToProbabilisticStructure(name, element); err != nil {
		return fmt.Errorf("failed to add to count-min sketch: %w", err)
	}

	fmt.Printf("✓ Incremented count for '%s' in CMS '%s'\n", string(element), name)
	return nil
}

func handleCMSQuery(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 3 {
		return fmt.Errorf("usage: cms_query <n> <element>")
	}

	name := parts[1]
	element := []byte(parts[2])

	count, err := kvEngine.QueryProbabilisticStructure(name, element)
	if err != nil {
		return fmt.Errorf("failed to query count-min sketch: %w", err)
	}

	fmt.Printf("Estimated frequency of '%s': %d\n", string(element), count)
	return nil
}

func handleCMSDelete(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 2 {
		return fmt.Errorf("usage: cms_delete <n>")
	}

	name := parts[1]

	if err := kvEngine.DeleteProbabilisticStructure(name); err != nil {
		return fmt.Errorf("failed to delete count-min sketch: %w", err)
	}

	fmt.Printf("✓ Count-Min Sketch '%s' deleted\n", name)
	return nil
}

func handleHLLCreate(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 3 {
		return fmt.Errorf("usage: hll_create <n> <precision>")
	}

	name := parts[1]
	precision, err := strconv.Atoi(parts[2])
	if err != nil || precision < 4 || precision > 16 {
		return fmt.Errorf("invalid precision (must be between 4 and 16)")
	}

	// Create HLL using map[string]int
	// type: 3 = HLL
	// p: precision (4-16)
	params := map[string]int{
		"type": 3,
		"p":    precision,
	}

	if err := kvEngine.CreateProbabilisticStructure(name, params); err != nil {
		return fmt.Errorf("failed to create hyperloglog: %w", err)
	}

	fmt.Printf("✓ HyperLogLog '%s' created (precision=%d)\n", name, precision)
	return nil
}

func handleHLLAdd(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 3 {
		return fmt.Errorf("usage: hll_add <n> <element>")
	}

	name := parts[1]
	element := []byte(parts[2])

	if err := kvEngine.AddToProbabilisticStructure(name, element); err != nil {
		return fmt.Errorf("failed to add to hyperloglog: %w", err)
	}

	fmt.Printf("✓ Added '%s' to HyperLogLog '%s'\n", string(element), name)
	return nil
}

func handleHLLCardinality(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 2 {
		return fmt.Errorf("usage: hll_cardinality <n>")
	}

	name := parts[1]

	cardinality, err := kvEngine.QueryProbabilisticStructure(name, nil)
	if err != nil {
		return fmt.Errorf("failed to query hyperloglog: %w", err)
	}

	fmt.Printf("Estimated cardinality: %d unique elements\n", cardinality)
	return nil
}

func handleHLLDelete(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 2 {
		return fmt.Errorf("usage: hll_delete <n>")
	}

	name := parts[1]

	if err := kvEngine.DeleteProbabilisticStructure(name); err != nil {
		return fmt.Errorf("failed to delete hyperloglog: %w", err)
	}

	fmt.Printf("✓ HyperLogLog '%s' deleted\n", name)
	return nil
}

func handleSimHashStore(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 3 {
		return fmt.Errorf("usage: simhash_store <n> <text>")
	}

	name := parts[1]
	text := strings.Join(parts[2:], " ")

	// Create SimHash using map[string]int
	// type: 4 = SimHash
	// bits: number of bits for hash (default 64)
	params := map[string]int{
		"type": 4,
		"bits": 64, // standard 64-bit SimHash
	}

	if err := kvEngine.CreateProbabilisticStructure(name, params); err != nil {
		return fmt.Errorf("failed to create simhash structure: %w", err)
	}

	// Now add the text to compute the fingerprint
	if err := kvEngine.AddToProbabilisticStructure(name, []byte(text)); err != nil {
		return fmt.Errorf("failed to store simhash fingerprint: %w", err)
	}

	fmt.Printf("✓ SimHash fingerprint stored as '%s'\n", name)
	return nil
}

func handleSimHashDistance(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 3 {
		return fmt.Errorf("usage: simhash_distance <name1> <name2>")
	}

	name1 := parts[1]
	name2 := parts[2]

	// For SimHash distance, we need to get both fingerprints and calculate
	// This would require a special method or we calculate it here
	fmt.Printf("Note: SimHash distance calculation between '%s' and '%s'\n", name1, name2)
	fmt.Println("This feature requires retrieving both fingerprints and calculating Hamming distance")
	fmt.Println("Implementation depends on how SimHash is stored in your engine")
	
	return nil
}

// ========== SYSTEM OPERATIONS HANDLERS ==========

func handleStats(kvEngine *engine.KVEngine, parts []string) error {
	stats := kvEngine.GetMemtableStats()
	walStats := kvEngine.GetWALStats()

	fmt.Println("╔════════════════════════════════════════════════════════╗")
	fmt.Println("║              KV Engine Statistics                      ║")
	fmt.Println("╠════════════════════════════════════════════════════════╣")
	fmt.Printf("║  Memtable Implementation: %-28s ║\n", stats.Implementation)
	fmt.Printf("║  Active Memtable Size:    %-6d records           ║\n", stats.ActiveSize)
	fmt.Printf("║  Active Memtable Full:    %-28v ║\n", stats.ActiveIsFull)
	fmt.Printf("║  Immutable Memtables:     %-6d tables            ║\n", stats.ImmutableCount)
	fmt.Printf("║  Total Records (Memory):  %-6d records           ║\n", stats.TotalRecords)
	fmt.Println("╠════════════════════════════════════════════════════════╣")
	fmt.Printf("║  WAL Segments:            %-6d segments          ║\n", walStats.SegmentCount)
	fmt.Printf("║  WAL Active Segment:      %-6d                   ║\n", walStats.ActiveSegmentID)
	fmt.Printf("║  WAL Total Blocks:        %-6d blocks            ║\n", walStats.TotalBlocks)
	fmt.Printf("║  WAL Max LSN:             %-6d                   ║\n", walStats.MaxLSN)
	fmt.Println("╚════════════════════════════════════════════════════════╝")

	return nil
}

func handleSync(kvEngine *engine.KVEngine, parts []string) error {
	fmt.Println("Syncing WAL to disk...")
	if err := kvEngine.SyncWAL(); err != nil {
		return fmt.Errorf("sync failed: %w", err)
	}

	fmt.Println("✓ WAL synced successfully")
	return nil
}

func handleFlush(kvEngine *engine.KVEngine, parts []string) error {
	fmt.Println("Flushing memtable to disk...")
	if err := kvEngine.Flush(); err != nil {
		return fmt.Errorf("flush failed: %w", err)
	}

	fmt.Println("✓ Memtable flushed successfully")
	return nil
}

func handleCompact(kvEngine *engine.KVEngine, parts []string) error {
	fmt.Println("Triggering compaction...")
	if err := kvEngine.CompactNow(); err != nil {
		return fmt.Errorf("compaction failed: %w", err)
	}

	fmt.Println("✓ Compaction completed successfully")
	return nil
}

// ========== UTILITY FUNCTIONS ==========

func isPrintable(data []byte) bool {
	for _, b := range data {
		if b < 32 || b > 126 {
			return false
		}
	}
	return true
}

func formatValue(value []byte) string {
	maxLen := 50
	if isPrintable(value) {
		str := string(value)
		if len(str) > maxLen {
			return str[:maxLen] + "..."
		}
		return str
	}
	
	hexStr := hex.EncodeToString(value)
	if len(hexStr) > maxLen {
		return "0x" + hexStr[:maxLen] + "..."
	}
	return "0x" + hexStr
}

func clearScreen() {
	fmt.Print("\033[H\033[2J")
}

// ========== ERROR HANDLING UTILITIES ==========

// getEngineError extracts EngineError from error
func getEngineError(err error) (*types.EngineError, bool) {
	if err == nil {
		return nil, false
	}
	
	if engineErr, ok := err.(*types.EngineError); ok {
		return engineErr, true
	}
	return nil, false
}

// isErrorCode checks if error matches specific error code
func isErrorCode(err error, code types.ErrorCode) bool {
	if engineErr, ok := getEngineError(err); ok {
		return engineErr.Code == code
	}
	return false
}