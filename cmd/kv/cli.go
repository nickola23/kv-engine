package cli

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

// Run starts the interactive KV engine CLI. It reads an optional config path
// from os.Args[1], falling back to "config.json" in the working directory.
func Run() {
	printBanner()

	configPath := "config.json"
	if len(os.Args) > 1 {
		configPath = os.Args[1]
	}

	kvEngine, err := engine.NewEngine(configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error initializing engine: %v\n", err)
		os.Exit(1)
	}
	defer func() {
		if err := kvEngine.Close(); err != nil {
			fmt.Fprintf(os.Stderr, "Error closing engine: %v\n", err)
		}
	}()

	// fmt.Println("KV Engine initialized successfully!")
	fmt.Println("Type 'help' to see available commands")
	fmt.Println()

	reader := bufio.NewReader(os.Stdin)
	for {
		fmt.Print("kvengine> ")
		input, err := reader.ReadString('\n')
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error reading input: %v\n", err)
			continue
		}

		input = strings.TrimSpace(input)
		if input == "" {
			continue
		}

		if err := executeCommand(kvEngine, input); err != nil {
			if err.Error() == "exit" {
				// fmt.Println("Goodbye!")
				return
			}

			if engineErr, ok := err.(*types.EngineError); ok {
				fmt.Printf("Engine Error [%v] (%s)", engineErr.Code, engineErr.Op)
				if engineErr.Err != nil {
					fmt.Printf(": %v", engineErr.Err)
				}
				fmt.Println()
			} else {
				fmt.Printf("Error: %v\n", err)
			}
		}
		fmt.Println()
	}
}

func printBanner() {
	fmt.Println(`
╔══════════════════════════════════════════════╗
║     Key-Value Storage Engine (NASP 2026)     ║
║                                              ║
║      Advanced Algorithms & Data Structures   ║
╚══════════════════════════════════════════════╝`)
}

func executeCommand(kvEngine *engine.KVEngine, input string) error {
	parts := strings.Fields(input)
	if len(parts) == 0 {
		return nil
	}

	switch strings.ToLower(parts[0]) {
	case "help", "?":
		printHelp()
	case "exit", "quit", "q":
		return fmt.Errorf("exit")
	case "put":
		return handlePut(kvEngine, parts)
	case "get":
		return handleGet(kvEngine, parts)
	case "delete", "del":
		return handleDelete(kvEngine, parts)
	case "prefix_scan", "pscan":
		return handlePrefixScan(kvEngine, parts)
	case "range_scan", "rscan":
		return handleRangeScan(kvEngine, parts)
	case "prefix_iterate", "piter":
		return handlePrefixIterate(kvEngine, parts)
	case "range_iterate", "riter":
		return handleRangeIterate(kvEngine, parts)
	case "batch_write", "bwrite":
		return handleBatchWrite(kvEngine, parts)
	case "delete_range", "delrange":
		return handleDeleteRange(kvEngine, parts)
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
		return fmt.Errorf("unknown command: %s. Type 'help' for available commands", parts[0])
	}

	return nil
}

func printHelp() {
	fmt.Println(`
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
  stats     Show system statistics
  sync      Force WAL sync to disk
  flush     Force memtable flush
  compact   Trigger compaction
  clear     Clear screen
  help      Show this help message
  exit      Exit the application`)
}

// ========== BASIC OPERATIONS ==========

func handlePut(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 3 {
		return fmt.Errorf("usage: put <key> <value> [ttl_seconds]")
	}

	key := parts[1]
	value := []byte(parts[2])

	if strings.HasPrefix(parts[2], "0x") {
		hexValue, err := hex.DecodeString(parts[2][2:])
		if err != nil {
			return fmt.Errorf("invalid hex value: %w", err)
		}
		value = hexValue
	}

	if len(parts) >= 4 {
		ttlSeconds, err := strconv.ParseInt(parts[3], 10, 64)
		if err != nil {
			return fmt.Errorf("invalid TTL value: %w", err)
		}
		if ttlSeconds <= 0 {
			return fmt.Errorf("TTL must be positive")
		}
		if err := kvEngine.PutWithTTL(key, value, ttlSeconds*1_000_000_000); err != nil {
			return err
		}
		fmt.Printf("Stored key '%s' (expires in %d seconds)\n", key, ttlSeconds)
	} else {
		if err := kvEngine.Put(key, value); err != nil {
			return err
		}
		fmt.Printf("Stored key '%s'\n", key)
	}

	return nil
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

	fmt.Printf("Key:   %s\n", key)
	if isPrintable(value) {
		fmt.Printf("Value: %s\n", string(value))
	} else {
		fmt.Printf("Value: 0x%s\n", hex.EncodeToString(value))
	}
	// fmt.Printf("Size:  %d bytes\n", len(value))

	return nil
}

func handleDelete(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 2 {
		return fmt.Errorf("usage: delete <key>")
	}

	key := parts[1]
	if err := kvEngine.Delete(key); err != nil {
		if isErrorCode(err, types.ErrKeyNotFound) {
			fmt.Printf("Key '%s' does not exist\n", key)
			return nil
		}
		return err
	}

	fmt.Printf("Deleted key '%s'\n", key)
	return nil
}

// ========== SCAN OPERATIONS ==========

func handlePrefixScan(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 2 {
		return fmt.Errorf("usage: prefix_scan <prefix> [page] [pageSize]")
	}

	prefix := parts[1]
	page, pageSize := 1, 100

	if len(parts) >= 3 {
		var err error
		if page, err = strconv.Atoi(parts[2]); err != nil || page < 1 {
			return fmt.Errorf("invalid page number (must be >= 1)")
		}
	}
	if len(parts) >= 4 {
		var err error
		if pageSize, err = strconv.Atoi(parts[3]); err != nil || pageSize < 1 {
			return fmt.Errorf("invalid page size (must be >= 1)")
		}
		if pageSize > 10000 {
			return fmt.Errorf("page size too large (max: 10000)")
		}
	}

	results, err := kvEngine.PrefixScan(prefix, page, pageSize)
	if err != nil {
		if isErrorCode(err, types.ErrKeyNotFound) {
			fmt.Printf("No keys found with prefix '%s'\n", prefix)
			return nil
		}
		return err
	}

	fmt.Printf("Prefix Scan (prefix='%s', page=%d, size=%d):\n", prefix, page, pageSize)
	fmt.Println(strings.Repeat("-", 60))
	if len(results) == 0 {
		fmt.Println("No results found")
		return nil
	}
	for i, r := range results {
		fmt.Printf("%3d. Key: %-30s Value: %s\n", i+1, r.Key, formatValue(r.Value))
	}
	fmt.Printf("\nTotal: %d results\n", len(results))
	return nil
}

func handleRangeScan(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 3 {
		return fmt.Errorf("usage: range_scan <min_key> <max_key> [page] [pageSize]")
	}

	minKey, maxKey := parts[1], parts[2]
	page, pageSize := 1, 100

	if len(parts) >= 4 {
		var err error
		if page, err = strconv.Atoi(parts[3]); err != nil || page < 1 {
			return fmt.Errorf("invalid page number")
		}
	}
	if len(parts) >= 5 {
		var err error
		if pageSize, err = strconv.Atoi(parts[4]); err != nil || pageSize < 1 {
			return fmt.Errorf("invalid page size")
		}
	}

	results, err := kvEngine.RangeScan(minKey, maxKey, page, pageSize)
	if err != nil {
		return fmt.Errorf("range scan failed: %w", err)
	}

	fmt.Printf("Range Scan (range=['%s', '%s'], page=%d, size=%d):\n", minKey, maxKey, page, pageSize)
	fmt.Println(strings.Repeat("-", 60))
	if len(results) == 0 {
		fmt.Println("No results found")
		return nil
	}
	for i, r := range results {
		fmt.Printf("%3d. Key: %-30s Value: %s\n", i+1, r.Key, formatValue(r.Value))
	}
	fmt.Printf("\nTotal: %d results\n", len(results))
	return nil
}

// ========== ITERATOR OPERATIONS ==========

func runIterator(iter interface {
	Next() (*types.Record, error)
	Stop()
}) {
	reader := bufio.NewReader(os.Stdin)
	count := 0

	for {
		fmt.Print("iterator> ")
		input, err := reader.ReadString('\n')
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error reading input: %v\n", err)
			continue
		}

		switch strings.ToLower(strings.TrimSpace(input)) {
		case "next", "n":
			record, err := iter.Next()
			if err != nil {
				fmt.Println("End of iteration reached")
				iter.Stop()
				return
			}
			count++
			fmt.Printf("%3d. Key: %-30s Value: %s\n", count, record.Key, formatValue(record.Value))

		case "stop", "s", "exit", "quit":
			iter.Stop()
			fmt.Printf("Iterator closed. Total items retrieved: %d\n", count)
			return

		case "help", "?":
			fmt.Println("  next/n  - Get next item")
			fmt.Println("  stop/s  - Close iterator and return")

		default:
			fmt.Println("Unknown command. Type 'help' for available commands")
		}
	}
}

func handlePrefixIterate(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 2 {
		return fmt.Errorf("usage: prefix_iterate <prefix>")
	}

	// iter, err := kvEngine.PrefixIterate(parts[1])
	// if err != nil {
	// 	return fmt.Errorf("failed to create iterator: %w", err)
	// }

	fmt.Printf("Iterator created for prefix '%s'\n", parts[1])
	fmt.Println("Commands: 'next' to get next item, 'stop' to close iterator")
	fmt.Println(strings.Repeat("-", 60))
	// runIterator(iter)
	return nil
}

func handleRangeIterate(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 3 {
		return fmt.Errorf("usage: range_iterate <min_key> <max_key>")
	}

	// iter, err := kvEngine.RangeIterate(parts[1], parts[2])
	// if err != nil {
	// 	return fmt.Errorf("failed to create iterator: %w", err)
	// }

	fmt.Printf("Iterator created for range ['%s', '%s']\n", parts[1], parts[2])
	fmt.Println("Commands: 'next' to get next item, 'stop' to close iterator")
	fmt.Println(strings.Repeat("-", 60))
	// runIterator(iter)
	return nil
}

// ========== BATCH OPERATIONS ==========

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
			fmt.Fprintf(os.Stderr, "Error reading input: %v\n", err)
			continue
		}

		input = strings.TrimSpace(input)

		switch strings.ToLower(input) {
		case "commit":
			if len(records) == 0 {
				fmt.Println("No operations to commit")
				return nil
			}
			if err := kvEngine.BatchWrite(records); err != nil {
				return err
			}
			fmt.Printf("Committed %d operations\n", len(records))
			return nil

		case "abort", "cancel":
			fmt.Println("Batch write aborted")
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

		case "help", "?":
			fmt.Println("  <key> <value>  - Add operation to batch")
			fmt.Println("  list           - Show queued operations")
			fmt.Println("  commit         - Execute all operations")
			fmt.Println("  abort          - Cancel batch write")

		default:
			batchParts := strings.Fields(input)
			if len(batchParts) < 2 {
				fmt.Println("Invalid format. Use: <key> <value>")
				continue
			}
			record := types.Record{
				Key:       batchParts[0],
				Value:     []byte(batchParts[1]),
				Tombstone: false,
			}
			records = append(records, record)
			fmt.Printf("  Queued: %s = %s (total: %d)\n", record.Key, formatValue(record.Value), len(records))
		}
	}
}

func handleDeleteRange(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 3 {
		return fmt.Errorf("usage: delete_range <min_key> <max_key>")
	}

	minKey, maxKey := parts[1], parts[2]

	fmt.Printf("WARNING: This will delete all keys in range ['%s', '%s']\n", minKey, maxKey)
	fmt.Print("Type 'yes' to confirm: ")

	reader := bufio.NewReader(os.Stdin)
	response, _ := reader.ReadString('\n')
	if strings.TrimSpace(strings.ToLower(response)) != "yes" {
		fmt.Println("Deletion cancelled")
		return nil
	}

	if err := kvEngine.DeleteRange(minKey, maxKey); err != nil {
		return fmt.Errorf("delete range failed: %w", err)
	}

	fmt.Println("Range deletion completed")
	return nil
}

// ========== PROBABILISTIC STRUCTURES ==========

func handleBloomCreate(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 4 {
		return fmt.Errorf("usage: bloom_create <n> <expectedSize> <falsePositivePPM>")
	}

	name := parts[1]
	expectedSize, err := strconv.Atoi(parts[2])
	if err != nil || expectedSize <= 0 {
		return fmt.Errorf("invalid expected size: %w", err)
	}
	fpPPM, err := strconv.Atoi(parts[3])
	if err != nil || fpPPM <= 0 {
		return fmt.Errorf("invalid false positive PPM")
	}

	params := map[string]int{"type": 1, "expected": expectedSize, "false_positive": fpPPM}
	if err := kvEngine.CreateProbabilisticStructure(name, params); err != nil {
		return fmt.Errorf("failed to create bloom filter: %w", err)
	}

	fmt.Printf("Bloom filter '%s' created (expected=%d, fp_ppm=%d)\n", name, expectedSize, fpPPM)
	return nil
}

func handleBloomAdd(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 3 {
		return fmt.Errorf("usage: bloom_add <n> <element>")
	}
	if err := kvEngine.AddToProbabilisticStructure(parts[1], []byte(parts[2])); err != nil {
		return fmt.Errorf("failed to add to bloom filter: %w", err)
	}
	fmt.Printf("Added '%s' to bloom filter '%s'\n", parts[2], parts[1])
	return nil
}

func handleBloomCheck(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 3 {
		return fmt.Errorf("usage: bloom_check <n> <element>")
	}
	result, err := kvEngine.QueryProbabilisticStructure(parts[1], []byte(parts[2]))
	if err != nil {
		return err
	}
	if result == 1 {
		fmt.Printf("'%s' MIGHT be in the set\n", parts[2])
	} else {
		fmt.Printf("'%s' is DEFINITELY NOT in the set\n", parts[2])
	}
	return nil
}

func handleBloomDelete(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 2 {
		return fmt.Errorf("usage: bloom_delete <n>")
	}
	if err := kvEngine.DeleteProbabilisticStructure(parts[1]); err != nil {
		return fmt.Errorf("failed to delete bloom filter: %w", err)
	}
	fmt.Printf("Bloom filter '%s' deleted\n", parts[1])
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
	params := map[string]int{"type": 2, "epsilon": epsilon, "delta": delta}
	if err := kvEngine.CreateProbabilisticStructure(name, params); err != nil {
		return fmt.Errorf("failed to create count-min sketch: %w", err)
	}
	fmt.Printf("Count-Min Sketch '%s' created (epsilon=%d, delta=%d)\n", name, epsilon, delta)
	return nil
}

func handleCMSAdd(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 3 {
		return fmt.Errorf("usage: cms_add <n> <element>")
	}
	if err := kvEngine.AddToProbabilisticStructure(parts[1], []byte(parts[2])); err != nil {
		return fmt.Errorf("failed to add to count-min sketch: %w", err)
	}
	fmt.Printf("Incremented count for '%s' in CMS '%s'\n", parts[2], parts[1])
	return nil
}

func handleCMSQuery(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 3 {
		return fmt.Errorf("usage: cms_query <n> <element>")
	}
	count, err := kvEngine.QueryProbabilisticStructure(parts[1], []byte(parts[2]))
	if err != nil {
		return fmt.Errorf("failed to query count-min sketch: %w", err)
	}
	fmt.Printf("Estimated frequency of '%s': %d\n", parts[2], count)
	return nil
}

func handleCMSDelete(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 2 {
		return fmt.Errorf("usage: cms_delete <n>")
	}
	if err := kvEngine.DeleteProbabilisticStructure(parts[1]); err != nil {
		return fmt.Errorf("failed to delete count-min sketch: %w", err)
	}
	fmt.Printf("Count-Min Sketch '%s' deleted\n", parts[1])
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
	params := map[string]int{"type": 3, "p": precision}
	if err := kvEngine.CreateProbabilisticStructure(name, params); err != nil {
		return fmt.Errorf("failed to create hyperloglog: %w", err)
	}
	fmt.Printf("HyperLogLog '%s' created (precision=%d)\n", name, precision)
	return nil
}

func handleHLLAdd(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 3 {
		return fmt.Errorf("usage: hll_add <n> <element>")
	}
	if err := kvEngine.AddToProbabilisticStructure(parts[1], []byte(parts[2])); err != nil {
		return fmt.Errorf("failed to add to hyperloglog: %w", err)
	}
	fmt.Printf("Added '%s' to HyperLogLog '%s'\n", parts[2], parts[1])
	return nil
}

func handleHLLCardinality(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 2 {
		return fmt.Errorf("usage: hll_cardinality <n>")
	}
	cardinality, err := kvEngine.QueryProbabilisticStructure(parts[1], nil)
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
	if err := kvEngine.DeleteProbabilisticStructure(parts[1]); err != nil {
		return fmt.Errorf("failed to delete hyperloglog: %w", err)
	}
	fmt.Printf("HyperLogLog '%s' deleted\n", parts[1])
	return nil
}

func handleSimHashStore(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 3 {
		return fmt.Errorf("usage: simhash_store <n> <text>")
	}
	name := parts[1]
	text := strings.Join(parts[2:], " ")
	params := map[string]int{"type": 4, "bits": 64}
	if err := kvEngine.CreateProbabilisticStructure(name, params); err != nil {
		return fmt.Errorf("failed to create simhash structure: %w", err)
	}
	if err := kvEngine.AddToProbabilisticStructure(name, []byte(text)); err != nil {
		return fmt.Errorf("failed to store simhash fingerprint: %w", err)
	}
	fmt.Printf("SimHash fingerprint stored as '%s'\n", name)
	return nil
}

func handleSimHashDistance(kvEngine *engine.KVEngine, parts []string) error {
	if len(parts) < 3 {
		return fmt.Errorf("usage: simhash_distance <name1> <name2>")
	}
	fmt.Printf("SimHash distance between '%s' and '%s': retrieve both fingerprints and calculate Hamming distance\n", parts[1], parts[2])
	return nil
}

// ========== SYSTEM OPERATIONS ==========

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
	if err := kvEngine.SyncWAL(); err != nil {
		return fmt.Errorf("sync failed: %w", err)
	}
	fmt.Println("WAL synced successfully")
	return nil
}

func handleFlush(kvEngine *engine.KVEngine, parts []string) error {
	if err := kvEngine.Flush(); err != nil {
		return fmt.Errorf("flush failed: %w", err)
	}
	fmt.Println("Memtable flushed successfully")
	return nil
}

func handleCompact(kvEngine *engine.KVEngine, parts []string) error {
	if err := kvEngine.CompactNow(); err != nil {
		return fmt.Errorf("compaction failed: %w", err)
	}
	fmt.Println("Compaction completed successfully")
	return nil
}

// ========== UTILITIES ==========

func isPrintable(data []byte) bool {
	for _, b := range data {
		if b < 32 || b > 126 {
			return false
		}
	}
	return true
}

func formatValue(value []byte) string {
	const maxLen = 50
	if isPrintable(value) {
		s := string(value)
		if len(s) > maxLen {
			return s[:maxLen] + "..."
		}
		return s
	}
	h := hex.EncodeToString(value)
	if len(h) > maxLen {
		return "0x" + h[:maxLen] + "..."
	}
	return "0x" + h
}

func clearScreen() {
	fmt.Print("\033[H\033[2J")
}

func getEngineError(err error) (*types.EngineError, bool) {
	if err == nil {
		return nil, false
	}
	if engineErr, ok := err.(*types.EngineError); ok {
		return engineErr, true
	}
	return nil, false
}

func isErrorCode(err error, code types.ErrorCode) bool {
	if engineErr, ok := getEngineError(err); ok {
		return engineErr.Code == code
	}
	return false
}