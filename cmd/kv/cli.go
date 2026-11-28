package cli

import (
	"KVengine-NASP/internal/engine"
	"KVengine-NASP/pkg/types"
	"bufio"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strconv"
	"strings"
)

// errExit is returned by a command that ends the session.
var errExit = errors.New("exit")

// session holds the engine and the single stdin reader shared by every
// interactive mode (using several bufio.Readers on stdin loses buffered input).
type session struct {
	kv  *engine.KVEngine
	in  *bufio.Reader
	out io.Writer
}

// readLine prompts and reads one line. io.EOF means stdin was closed.
func (s *session) readLine(prompt string) (string, error) {
	fmt.Fprint(s.out, prompt)
	line, err := s.in.ReadString('\n')
	if err != nil && !(err == io.EOF && line != "") {
		return "", err
	}
	return strings.TrimSpace(line), nil
}

// Run starts the interactive KV engine CLI. It reads an optional config path
// from os.Args[1], falling back to "config.json" in the working directory.
func Run() {
	printBanner()

	configPath := "config.json"
	if len(os.Args) > 1 {
		configPath = os.Args[1]
	}
	if _, err := os.Stat(configPath); err != nil {
		fmt.Printf("Config file %q not found, using built-in defaults\n", configPath)
		configPath = ""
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

	fmt.Println("Type 'help' to see available commands")
	fmt.Println()

	s := &session{kv: kvEngine, in: bufio.NewReader(os.Stdin), out: os.Stdout}
	for {
		input, err := s.readLine("kvengine> ")
		if err != nil {
			fmt.Println()
			return // stdin closed
		}
		if input == "" {
			continue
		}
		if err := s.execute(input); err != nil {
			if errors.Is(err, errExit) {
				return
			}
			printError(err)
		}
		fmt.Println()
	}
}

func printError(err error) {
	var ee *types.EngineError
	if errors.As(err, &ee) {
		// Report the innermost engine error code (the root cause).
		inner := ee
		for {
			var next *types.EngineError
			if inner.Err == nil || !errors.As(inner.Err, &next) {
				break
			}
			inner = next
		}
		fmt.Printf("Engine Error [%s] (%s)", inner.Code, inner.Op)
		if inner.Err != nil {
			fmt.Printf(": %v", inner.Err)
		}
		fmt.Println()
		return
	}
	fmt.Printf("Error: %v\n", err)
}

func printBanner() {
	fmt.Println(`
╔══════════════════════════════════════════════╗
║     Key-Value Storage Engine (NASP 2026)     ║
║                                              ║
║      Advanced Algorithms & Data Structures   ║
╚══════════════════════════════════════════════╝`)
}

func (s *session) execute(input string) error {
	parts := strings.Fields(input)
	if len(parts) == 0 {
		return nil
	}
	kv := s.kv

	switch strings.ToLower(parts[0]) {
	case "help", "?":
		printHelp()
	case "exit", "quit", "q":
		return errExit
	case "put":
		return handlePut(kv, parts)
	case "get":
		return handleGet(kv, parts)
	case "delete", "del":
		return handleDelete(kv, parts)
	case "prefix_scan", "pscan":
		return handlePrefixScan(kv, parts)
	case "range_scan", "rscan":
		return handleRangeScan(kv, parts)
	case "prefix_iterate", "piter":
		return s.handlePrefixIterate(parts)
	case "range_iterate", "riter":
		return s.handleRangeIterate(parts)
	case "batch_write", "bwrite":
		return s.handleBatchWrite()
	case "delete_range", "delrange":
		return s.handleDeleteRange(parts)
	case "bloom_create":
		return handleBloomCreate(kv, parts)
	case "bloom_add":
		return handleProbAdd(kv, parts, engine.ProbBloom, "bloom_add <name> <element>")
	case "bloom_check":
		return handleBloomCheck(kv, parts)
	case "bloom_delete":
		return handleProbDelete(kv, parts, engine.ProbBloom, "bloom_delete <name>")
	case "cms_create":
		return handleCMSCreate(kv, parts)
	case "cms_add":
		return handleProbAdd(kv, parts, engine.ProbCMS, "cms_add <name> <element>")
	case "cms_query":
		return handleCMSQuery(kv, parts)
	case "cms_delete":
		return handleProbDelete(kv, parts, engine.ProbCMS, "cms_delete <name>")
	case "hll_create":
		return handleHLLCreate(kv, parts)
	case "hll_add":
		return handleProbAdd(kv, parts, engine.ProbHLL, "hll_add <name> <element>")
	case "hll_cardinality", "hll_count":
		return handleHLLCardinality(kv, parts)
	case "hll_delete":
		return handleProbDelete(kv, parts, engine.ProbHLL, "hll_delete <name>")
	case "simhash_store":
		return handleSimHashStore(kv, parts)
	case "simhash_distance":
		return handleSimHashDistance(kv, parts)
	case "simhash_delete":
		return handleProbDelete(kv, parts, engine.ProbSimHash, "simhash_delete <name>")
	case "snapshot_create":
		return handleSnapshotCreate(kv)
	case "snapshot_get":
		return handleSnapshotGet(kv, parts)
	case "snapshot_list":
		return handleSnapshotList(kv)
	case "snapshot_delete":
		return handleSnapshotDelete(kv, parts)
	case "checkpoint":
		return handleCheckpoint(kv)
	case "backup":
		return handleBackup(kv)
	case "backup_incremental", "ibackup":
		return handleIncrementalBackup(kv)
	case "backup_list":
		return handleBackupList(kv)
	case "restore":
		return s.handleRestore(parts)
	case "validate":
		return handleValidate(kv)
	case "stats":
		return handleStats(kv)
	case "sync":
		return handleSync(kv)
	case "flush":
		return handleFlush(kv)
	case "compact":
		return handleCompact(kv)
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
  put <key> <value>              Add or update a key-value pair (0x.. for hex values)
  put <key> <value> <ttl>        Add with TTL (time-to-live in seconds)
  get <key>                      Retrieve value for a key
  delete <key>                   Delete a key

SCAN OPERATIONS:
  prefix_scan <prefix> [page] [size]     Scan keys with prefix (paginated, page starts at 1)
  range_scan <min> <max> [page] [size]   Scan keys in [min, max] (paginated)

ITERATOR OPERATIONS:
  prefix_iterate <prefix>        Iterate keys with prefix
  range_iterate <min> <max>      Iterate keys in [min, max]
  (inside the iterator: 'next' for the next item, 'stop' to close it)

BATCH OPERATIONS:
  batch_write                    Start batch mode ('<key> <value>', 'del <key>', 'commit')
  delete_range <min> <max>       Atomically delete all keys in [min, max]

PROBABILISTIC STRUCTURES:
  Bloom Filter:
    bloom_create <name> <expectedSize> <falsePositivePPM>
    bloom_add <name> <element>
    bloom_check <name> <element>
    bloom_delete <name>

  Count-Min Sketch:
    cms_create <name> <epsilonPPM> <deltaPPM>
    cms_add <name> <element>
    cms_query <name> <element>
    cms_delete <name>

  HyperLogLog:
    hll_create <name> <precision 4-16>
    hll_add <name> <element>
    hll_cardinality <name>
    hll_delete <name>

  SimHash:
    simhash_store <name> <text...>
    simhash_distance <name1> <name2>
    simhash_delete <name>

SNAPSHOTS & BACKUPS (enable Snapshots.Enabled / Backup.Enabled in config):
  snapshot_create                Take an in-memory snapshot
  snapshot_get <id> <key>        Read a key from a snapshot
  snapshot_list                  List snapshots
  snapshot_delete <id>           Delete a snapshot
  checkpoint                     Create a checkpoint (hard links)
  backup                         Create a full backup
  backup_incremental             Create an incremental backup
  backup_list                    List checkpoints and backups
  restore <name>                 Restore a checkpoint or backup

SYSTEM:
  stats     Show system statistics
  validate  Validate all SSTables against their Merkle trees
  sync      Force WAL sync to disk (every write is already synced)
  flush     Force memtable flush
  compact   Trigger compaction
  clear     Clear screen
  help      Show this help message
  exit      Exit the application`)
}

// ========== BASIC OPERATIONS ==========

func parseValue(raw string) ([]byte, error) {
	if strings.HasPrefix(raw, "0x") {
		v, err := hex.DecodeString(raw[2:])
		if err != nil {
			return nil, fmt.Errorf("invalid hex value: %w", err)
		}
		return v, nil
	}
	return []byte(raw), nil
}

func handlePut(kv *engine.KVEngine, parts []string) error {
	if len(parts) < 3 || len(parts) > 4 {
		return fmt.Errorf("usage: put <key> <value> [ttl_seconds]")
	}
	key := parts[1]
	value, err := parseValue(parts[2])
	if err != nil {
		return err
	}

	if len(parts) == 4 {
		ttlSeconds, err := strconv.ParseInt(parts[3], 10, 64)
		if err != nil || ttlSeconds <= 0 {
			return fmt.Errorf("TTL must be a positive number of seconds")
		}
		if err := kv.PutWithTTL(key, value, ttlSeconds*1_000_000_000); err != nil {
			return err
		}
		fmt.Printf("Stored key '%s' (expires in %d seconds)\n", key, ttlSeconds)
		return nil
	}
	if err := kv.Put(key, value); err != nil {
		return err
	}
	fmt.Printf("Stored key '%s'\n", key)
	return nil
}

func handleGet(kv *engine.KVEngine, parts []string) error {
	if len(parts) != 2 {
		return fmt.Errorf("usage: get <key>")
	}
	key := parts[1]
	value, err := kv.Get(key)
	if err != nil {
		if types.HasCode(err, types.ErrKeyNotFound) {
			fmt.Printf("Key '%s' not found\n", key)
			return nil
		}
		if types.HasCode(err, types.ErrKeyExpired) {
			fmt.Printf("Key '%s' has expired\n", key)
			return nil
		}
		return err
	}
	fmt.Printf("Key:   %s\n", key)
	if isPrintable(value) {
		fmt.Printf("Value: %s\n", string(value))
	} else {
		fmt.Printf("Value: 0x%s\n", hex.EncodeToString(value))
	}
	return nil
}

func handleDelete(kv *engine.KVEngine, parts []string) error {
	if len(parts) != 2 {
		return fmt.Errorf("usage: delete <key>")
	}
	if err := kv.Delete(parts[1]); err != nil {
		return err
	}
	fmt.Printf("Deleted key '%s'\n", parts[1])
	return nil
}

// ========== SCAN OPERATIONS ==========

func parsePage(args []string) (int, int, error) {
	page, size := 1, 100
	var err error
	if len(args) >= 1 {
		if page, err = strconv.Atoi(args[0]); err != nil || page < 1 {
			return 0, 0, fmt.Errorf("invalid page number (must be >= 1)")
		}
	}
	if len(args) >= 2 {
		if size, err = strconv.Atoi(args[1]); err != nil || size < 1 || size > 10000 {
			return 0, 0, fmt.Errorf("invalid page size (must be 1..10000)")
		}
	}
	return page, size, nil
}

func printRecords(title string, results []types.Record, page, size int) {
	fmt.Println(title)
	fmt.Println(strings.Repeat("-", 60))
	if len(results) == 0 {
		fmt.Println("No results found")
		return
	}
	for i, r := range results {
		fmt.Printf("%3d. Key: %-30s Value: %s\n", (page-1)*size+i+1, r.Key, formatValue(r.Value))
	}
	fmt.Printf("\nTotal on this page: %d\n", len(results))
}

func handlePrefixScan(kv *engine.KVEngine, parts []string) error {
	if len(parts) < 2 || len(parts) > 4 {
		return fmt.Errorf("usage: prefix_scan <prefix> [page] [pageSize]")
	}
	page, size, err := parsePage(parts[2:])
	if err != nil {
		return err
	}
	results, err := kv.PrefixScan(parts[1], page, size)
	if err != nil {
		return err
	}
	printRecords(fmt.Sprintf("Prefix Scan (prefix='%s', page=%d, size=%d):", parts[1], page, size), results, page, size)
	return nil
}

func handleRangeScan(kv *engine.KVEngine, parts []string) error {
	if len(parts) < 3 || len(parts) > 5 {
		return fmt.Errorf("usage: range_scan <min_key> <max_key> [page] [pageSize]")
	}
	page, size, err := parsePage(parts[3:])
	if err != nil {
		return err
	}
	results, err := kv.RangeScan(parts[1], parts[2], page, size)
	if err != nil {
		return err
	}
	printRecords(fmt.Sprintf("Range Scan (range=['%s', '%s'], page=%d, size=%d):", parts[1], parts[2], page, size), results, page, size)
	return nil
}

// ========== ITERATOR OPERATIONS ==========

func (s *session) runIterator(iter engine.Iterator) error {
	defer iter.Stop()
	fmt.Println("Commands: 'next' to get next item, 'stop' to close iterator")
	fmt.Println(strings.Repeat("-", 60))
	count := 0
	for {
		input, err := s.readLine("iterator> ")
		if err != nil {
			return nil
		}
		switch strings.ToLower(input) {
		case "next", "n":
			record, err := iter.Next()
			if err != nil {
				if types.HasCode(err, types.ErrIteratorDone) {
					fmt.Printf("End of iteration reached. Total items retrieved: %d\n", count)
					return nil
				}
				return err
			}
			count++
			fmt.Printf("%3d. Key: %-30s Value: %s\n", count, record.Key, formatValue(record.Value))
		case "stop", "s", "exit", "quit":
			fmt.Printf("Iterator closed. Total items retrieved: %d\n", count)
			return nil
		case "help", "?":
			fmt.Println("  next/n  - Get next item")
			fmt.Println("  stop/s  - Close iterator and return")
		case "":
		default:
			fmt.Println("Unknown command. Type 'help' for available commands")
		}
	}
}

func (s *session) handlePrefixIterate(parts []string) error {
	if len(parts) != 2 {
		return fmt.Errorf("usage: prefix_iterate <prefix>")
	}
	iter, err := s.kv.PrefixIterate(parts[1])
	if err != nil {
		return err
	}
	fmt.Printf("Iterator created for prefix '%s'\n", parts[1])
	return s.runIterator(iter)
}

func (s *session) handleRangeIterate(parts []string) error {
	if len(parts) != 3 {
		return fmt.Errorf("usage: range_iterate <min_key> <max_key>")
	}
	iter, err := s.kv.RangeIterate(parts[1], parts[2])
	if err != nil {
		return err
	}
	fmt.Printf("Iterator created for range ['%s', '%s']\n", parts[1], parts[2])
	return s.runIterator(iter)
}

// ========== BATCH OPERATIONS ==========

func (s *session) handleBatchWrite() error {
	fmt.Println("Entering batch write mode")
	fmt.Println("Enter operations one per line: '<key> <value>' or 'del <key>'")
	fmt.Println("Type 'commit' to apply all of them atomically, 'abort' to cancel")
	fmt.Println(strings.Repeat("-", 60))

	var records []types.Record
	for {
		input, err := s.readLine("batch> ")
		if err != nil {
			fmt.Println("Input closed, batch aborted")
			return nil
		}
		fields := strings.Fields(input)
		switch {
		case len(fields) == 0:
			continue
		case len(fields) == 1 && strings.EqualFold(fields[0], "commit"):
			if len(records) == 0 {
				fmt.Println("No operations to commit")
				return nil
			}
			if err := s.kv.BatchWrite(records); err != nil {
				return err
			}
			fmt.Printf("Committed %d operations\n", len(records))
			return nil
		case len(fields) == 1 && (strings.EqualFold(fields[0], "abort") || strings.EqualFold(fields[0], "cancel")):
			fmt.Println("Batch write aborted")
			return nil
		case len(fields) == 1 && strings.EqualFold(fields[0], "list"):
			if len(records) == 0 {
				fmt.Println("No operations queued")
			}
			for i, rec := range records {
				if rec.Tombstone {
					fmt.Printf("  %d. DELETE %s\n", i+1, rec.Key)
				} else {
					fmt.Printf("  %d. PUT %s = %s\n", i+1, rec.Key, formatValue(rec.Value))
				}
			}
		case len(fields) == 1 && (fields[0] == "help" || fields[0] == "?"):
			fmt.Println("  <key> <value>  - Queue a put")
			fmt.Println("  del <key>      - Queue a delete")
			fmt.Println("  list           - Show queued operations")
			fmt.Println("  commit         - Apply all operations atomically")
			fmt.Println("  abort          - Cancel batch write")
		case len(fields) == 2 && (strings.EqualFold(fields[0], "del") || strings.EqualFold(fields[0], "delete")):
			records = append(records, types.Record{Key: fields[1], Tombstone: true})
			fmt.Printf("  Queued: DELETE %s (total: %d)\n", fields[1], len(records))
		case len(fields) == 2:
			value, err := parseValue(fields[1])
			if err != nil {
				fmt.Println(err)
				continue
			}
			records = append(records, types.Record{Key: fields[0], Value: value})
			fmt.Printf("  Queued: PUT %s = %s (total: %d)\n", fields[0], formatValue(value), len(records))
		default:
			fmt.Println("Invalid format. Use: <key> <value>, del <key>, list, commit or abort")
		}
	}
}

func (s *session) handleDeleteRange(parts []string) error {
	if len(parts) != 3 {
		return fmt.Errorf("usage: delete_range <min_key> <max_key>")
	}
	fmt.Printf("WARNING: This will delete all keys in range ['%s', '%s']\n", parts[1], parts[2])
	response, err := s.readLine("Type 'yes' to confirm: ")
	if err != nil || strings.ToLower(response) != "yes" {
		fmt.Println("Deletion cancelled")
		return nil
	}
	if err := s.kv.DeleteRange(parts[1], parts[2]); err != nil {
		return err
	}
	fmt.Println("Range deletion completed")
	return nil
}

// ========== PROBABILISTIC STRUCTURES ==========

var probTypeNames = map[int]string{
	engine.ProbBloom:   "bloom filter",
	engine.ProbCMS:     "count-min sketch",
	engine.ProbHLL:     "hyperloglog",
	engine.ProbSimHash: "simhash",
}

// requireProbType makes sure name exists and has the expected type.
func requireProbType(kv *engine.KVEngine, name string, want int) error {
	got, err := kv.GetProbabilisticType(name)
	if err != nil {
		return err
	}
	if got != want {
		return fmt.Errorf("'%s' is a %s, not a %s", name, probTypeNames[got], probTypeNames[want])
	}
	return nil
}

func positiveInt(raw, what string) (int, error) {
	v, err := strconv.Atoi(raw)
	if err != nil || v <= 0 {
		return 0, fmt.Errorf("invalid %s: must be a positive integer", what)
	}
	return v, nil
}

func handleBloomCreate(kv *engine.KVEngine, parts []string) error {
	if len(parts) != 4 {
		return fmt.Errorf("usage: bloom_create <name> <expectedSize> <falsePositivePPM>")
	}
	expected, err := positiveInt(parts[2], "expected size")
	if err != nil {
		return err
	}
	fpPPM, err := positiveInt(parts[3], "false positive PPM")
	if err != nil {
		return err
	}
	if fpPPM >= 1_000_000 {
		return fmt.Errorf("false positive PPM must be below 1000000")
	}
	params := map[string]int{"type": engine.ProbBloom, "expected": expected, "false_positive": fpPPM}
	if err := kv.CreateProbabilisticStructure(parts[1], params); err != nil {
		return err
	}
	fmt.Printf("Bloom filter '%s' created (expected=%d, fp_ppm=%d)\n", parts[1], expected, fpPPM)
	return nil
}

func handleProbAdd(kv *engine.KVEngine, parts []string, want int, usage string) error {
	if len(parts) != 3 {
		return fmt.Errorf("usage: %s", usage)
	}
	if err := requireProbType(kv, parts[1], want); err != nil {
		return err
	}
	if err := kv.AddToProbabilisticStructure(parts[1], []byte(parts[2])); err != nil {
		return err
	}
	fmt.Printf("Added '%s' to %s '%s'\n", parts[2], probTypeNames[want], parts[1])
	return nil
}

func handleProbDelete(kv *engine.KVEngine, parts []string, want int, usage string) error {
	if len(parts) != 2 {
		return fmt.Errorf("usage: %s", usage)
	}
	if err := requireProbType(kv, parts[1], want); err != nil {
		return err
	}
	if err := kv.DeleteProbabilisticStructure(parts[1]); err != nil {
		return err
	}
	fmt.Printf("%s '%s' deleted\n", probTypeNames[want], parts[1])
	return nil
}

func handleBloomCheck(kv *engine.KVEngine, parts []string) error {
	if len(parts) != 3 {
		return fmt.Errorf("usage: bloom_check <name> <element>")
	}
	if err := requireProbType(kv, parts[1], engine.ProbBloom); err != nil {
		return err
	}
	result, err := kv.QueryProbabilisticStructure(parts[1], []byte(parts[2]))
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

func handleCMSCreate(kv *engine.KVEngine, parts []string) error {
	if len(parts) != 4 {
		return fmt.Errorf("usage: cms_create <name> <epsilonPPM> <deltaPPM>")
	}
	epsilon, err := positiveInt(parts[2], "epsilon PPM")
	if err != nil {
		return err
	}
	delta, err := positiveInt(parts[3], "delta PPM")
	if err != nil {
		return err
	}
	if delta >= 1_000_000 {
		return fmt.Errorf("delta PPM must be below 1000000")
	}
	params := map[string]int{"type": engine.ProbCMS, "epsilon": epsilon, "delta": delta}
	if err := kv.CreateProbabilisticStructure(parts[1], params); err != nil {
		return err
	}
	fmt.Printf("Count-Min Sketch '%s' created (epsilon=%d ppm, delta=%d ppm)\n", parts[1], epsilon, delta)
	return nil
}

func handleCMSQuery(kv *engine.KVEngine, parts []string) error {
	if len(parts) != 3 {
		return fmt.Errorf("usage: cms_query <name> <element>")
	}
	if err := requireProbType(kv, parts[1], engine.ProbCMS); err != nil {
		return err
	}
	count, err := kv.QueryProbabilisticStructure(parts[1], []byte(parts[2]))
	if err != nil {
		return err
	}
	fmt.Printf("Estimated frequency of '%s': %d\n", parts[2], count)
	return nil
}

func handleHLLCreate(kv *engine.KVEngine, parts []string) error {
	if len(parts) != 3 {
		return fmt.Errorf("usage: hll_create <name> <precision>")
	}
	precision, err := strconv.Atoi(parts[2])
	if err != nil || precision < 4 || precision > 16 {
		return fmt.Errorf("invalid precision (must be between 4 and 16)")
	}
	params := map[string]int{"type": engine.ProbHLL, "p": precision}
	if err := kv.CreateProbabilisticStructure(parts[1], params); err != nil {
		return err
	}
	fmt.Printf("HyperLogLog '%s' created (precision=%d)\n", parts[1], precision)
	return nil
}

func handleHLLCardinality(kv *engine.KVEngine, parts []string) error {
	if len(parts) != 2 {
		return fmt.Errorf("usage: hll_cardinality <name>")
	}
	if err := requireProbType(kv, parts[1], engine.ProbHLL); err != nil {
		return err
	}
	cardinality, err := kv.QueryProbabilisticStructure(parts[1], nil)
	if err != nil {
		return err
	}
	fmt.Printf("Estimated cardinality: %d unique elements\n", cardinality)
	return nil
}

func handleSimHashStore(kv *engine.KVEngine, parts []string) error {
	if len(parts) < 3 {
		return fmt.Errorf("usage: simhash_store <name> <text...>")
	}
	name := parts[1]
	params := map[string]int{"type": engine.ProbSimHash, "bits": 64}
	if err := kv.CreateProbabilisticStructure(name, params); err != nil {
		return err
	}
	// Every word is one feature of the document.
	for _, word := range parts[2:] {
		if err := kv.AddToProbabilisticStructure(name, []byte(strings.ToLower(word))); err != nil {
			return err
		}
	}
	fmt.Printf("SimHash fingerprint of %d words stored as '%s'\n", len(parts)-2, name)
	return nil
}

func handleSimHashDistance(kv *engine.KVEngine, parts []string) error {
	if len(parts) != 3 {
		return fmt.Errorf("usage: simhash_distance <name1> <name2>")
	}
	dist, err := kv.SimHashDistance(parts[1], parts[2])
	if err != nil {
		return err
	}
	fmt.Printf("Hamming distance between '%s' and '%s': %d (of 64 bits)\n", parts[1], parts[2], dist)
	return nil
}

// ========== SNAPSHOTS & BACKUPS ==========

func handleSnapshotCreate(kv *engine.KVEngine) error {
	id, err := kv.CreateSnapshot()
	if err != nil {
		return err
	}
	fmt.Printf("Snapshot %d created\n", id)
	return nil
}

func parseSnapshotID(raw string) (uint64, error) {
	id, err := strconv.ParseUint(raw, 10, 64)
	if err != nil || id == 0 {
		return 0, fmt.Errorf("invalid snapshot id")
	}
	return id, nil
}

func handleSnapshotGet(kv *engine.KVEngine, parts []string) error {
	if len(parts) != 3 {
		return fmt.Errorf("usage: snapshot_get <id> <key>")
	}
	id, err := parseSnapshotID(parts[1])
	if err != nil {
		return err
	}
	value, err := kv.SnapshotGet(id, parts[2])
	if err != nil {
		if types.HasCode(err, types.ErrKeyNotFound) {
			fmt.Printf("Key '%s' not found in snapshot %d (or the snapshot does not exist)\n", parts[2], id)
			return nil
		}
		return err
	}
	fmt.Printf("Snapshot %d  Key: %s  Value: %s\n", id, parts[2], formatValue(value))
	return nil
}

func handleSnapshotList(kv *engine.KVEngine) error {
	snaps, err := kv.ListSnapshots()
	if err != nil {
		return err
	}
	if len(snaps) == 0 {
		fmt.Println("No snapshots")
		return nil
	}
	ids := make([]uint64, 0, len(snaps))
	for id := range snaps {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		fmt.Printf("  %d  created %s\n", id, snaps[id].Format("2006-01-02 15:04:05"))
	}
	return nil
}

func handleSnapshotDelete(kv *engine.KVEngine, parts []string) error {
	if len(parts) != 2 {
		return fmt.Errorf("usage: snapshot_delete <id>")
	}
	id, err := parseSnapshotID(parts[1])
	if err != nil {
		return err
	}
	if err := kv.DeleteSnapshot(id); err != nil {
		return err
	}
	fmt.Printf("Snapshot %d deleted\n", id)
	return nil
}

func handleCheckpoint(kv *engine.KVEngine) error {
	name, err := kv.Checkpoint()
	if err != nil {
		return err
	}
	fmt.Printf("Checkpoint '%s' created\n", name)
	return nil
}

func handleBackup(kv *engine.KVEngine) error {
	name, err := kv.FullBackup()
	if err != nil {
		return err
	}
	fmt.Printf("Full backup '%s' created\n", name)
	return nil
}

func handleIncrementalBackup(kv *engine.KVEngine) error {
	name, err := kv.IncrementalBackup()
	if err != nil {
		return err
	}
	fmt.Printf("Incremental backup '%s' created\n", name)
	return nil
}

func handleBackupList(kv *engine.KVEngine) error {
	list, err := kv.ListBackups()
	if err != nil {
		return err
	}
	show := func(title string, names []string) {
		fmt.Printf("%s:\n", title)
		if len(names) == 0 {
			fmt.Println("  (none)")
		}
		for _, n := range names {
			fmt.Printf("  %s\n", n)
		}
	}
	show("Checkpoints", list.Checkpoints)
	show("Full backups", list.Full)
	show("Incremental backups", list.Incremental)
	return nil
}

func (s *session) handleRestore(parts []string) error {
	if len(parts) != 2 {
		return fmt.Errorf("usage: restore <name>")
	}
	fmt.Printf("WARNING: the current data will be replaced by '%s'\n", parts[1])
	response, err := s.readLine("Type 'yes' to confirm: ")
	if err != nil || strings.ToLower(response) != "yes" {
		fmt.Println("Restore cancelled")
		return nil
	}
	if err := s.kv.Restore(parts[1]); err != nil {
		return err
	}
	fmt.Printf("Restored from '%s'\n", parts[1])
	return nil
}

// ========== SYSTEM OPERATIONS ==========

func handleValidate(kv *engine.KVEngine) error {
	results, err := kv.ValidateSSTables()
	if err != nil {
		return err
	}
	if len(results) == 0 {
		fmt.Println("No SSTables on disk")
		return nil
	}
	bad := 0
	for _, r := range results {
		switch {
		case r.Err != nil:
			bad++
			fmt.Printf("  L%d %s: ERROR %v\n", r.Level, r.Path, r.Err)
		case !r.OK:
			bad++
			fmt.Printf("  L%d %s: CORRUPTED (first bad data block: %d)\n", r.Level, r.Path, r.BadBlock)
		default:
			fmt.Printf("  L%d %s: OK\n", r.Level, r.Path)
		}
	}
	fmt.Printf("%d SSTable(s) checked, %d corrupted\n", len(results), bad)
	return nil
}

func handleStats(kv *engine.KVEngine) error {
	stats := kv.GetMemtableStats()
	walStats := kv.GetWALStats()
	levels := kv.GetLSMStats()

	fmt.Println("╔════════════════════════════════════════════════════════╗")
	fmt.Println("║              KV Engine Statistics                      ║")
	fmt.Println("╠════════════════════════════════════════════════════════╣")
	fmt.Printf("║  Memtable Implementation: %-28s ║\n", stats.Implementation)
	fmt.Printf("║  Active Memtable Size:    %-8d records             ║\n", stats.ActiveSize)
	fmt.Printf("║  Read-only Memtables:     %-8d tables              ║\n", stats.ImmutableCount)
	fmt.Printf("║  Total Records (Memory):  %-8d records             ║\n", stats.TotalRecords)
	fmt.Println("╠════════════════════════════════════════════════════════╣")
	fmt.Printf("║  WAL Segments:            %-8d segments            ║\n", walStats.SegmentCount)
	fmt.Printf("║  WAL Active Segment:      %-8d                     ║\n", walStats.ActiveSegmentID)
	fmt.Printf("║  WAL Total Blocks:        %-8d blocks              ║\n", walStats.TotalBlocks)
	fmt.Println("╠════════════════════════════════════════════════════════╣")
	for _, l := range levels {
		fmt.Printf("║  Level %d: %4d SSTables %10d records %8d KB ║\n", l.Level, l.Tables, l.Records, l.Bytes/1024)
	}
	fmt.Println("╚════════════════════════════════════════════════════════╝")
	return nil
}

func handleSync(kv *engine.KVEngine) error {
	if err := kv.SyncWAL(); err != nil {
		return err
	}
	fmt.Println("WAL synced successfully")
	return nil
}

func handleFlush(kv *engine.KVEngine) error {
	if err := kv.Flush(); err != nil {
		return err
	}
	fmt.Println("Memtables flushed successfully")
	return nil
}

func handleCompact(kv *engine.KVEngine) error {
	if err := kv.CompactNow(); err != nil {
		return err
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
