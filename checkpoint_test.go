// Copyright 2019 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package pebble

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/crlib/testutils/leaktest"
	"github.com/cockroachdb/datadriven"
	"github.com/cockroachdb/pebble/internal/base"
	"github.com/cockroachdb/pebble/internal/manifest"
	"github.com/cockroachdb/pebble/internal/testutils"
	"github.com/cockroachdb/pebble/objstorage/objstorageprovider"
	"github.com/cockroachdb/pebble/objstorage/remote"
	"github.com/cockroachdb/pebble/record"
	"github.com/cockroachdb/pebble/sstable"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/cockroachdb/pebble/vfs/errorfs"
	"github.com/stretchr/testify/require"
)

func testCheckpointImpl(t *testing.T, ddFile string, createOnShared bool) {
	dbs := make(map[string]*DB)
	defer func() {
		for _, db := range dbs {
			if db.closed.Load() == nil {
				require.NoError(t, db.Close())
			}
		}
	}()

	mem := vfs.NewMem()
	var memLog base.InMemLogger
	remoteMem := remote.NewInMem()
	makeOptions := func() *Options {
		opts := &Options{
			FS:                          vfs.WithLogging(mem, memLog.Infof),
			FormatMajorVersion:          internalFormatNewest,
			L0CompactionThreshold:       10,
			DisableAutomaticCompactions: true,
			Logger:                      testutils.Logger{T: t},
		}
		opts.RemoteStorage = remote.MakeSimpleFactory(map[remote.Locator]remote.Storage{
			remote.MakeLocator(""): remoteMem,
		})
		if createOnShared {
			opts.CreateOnShared = remote.CreateOnSharedAll
		}
		opts.DisableTableStats = true
		opts.private.testingAlwaysWaitForCleanup = true
		// The testdata captures file open patterns that match the V1 iterator
		// stack. TODO(radu): port to V2.
		opts.IteratorStack = IteratorStackV1
		return opts
	}

	datadriven.RunTest(t, ddFile, func(t *testing.T, td *datadriven.TestData) string {
		switch td.Cmd {
		case "batch":
			if len(td.CmdArgs) != 1 {
				return "batch <db>"
			}
			memLog.Reset()
			d := dbs[td.CmdArgs[0].String()]
			b := d.NewBatch()
			if err := runBatchDefineCmd(td, b); err != nil {
				return err.Error()
			}
			if err := b.Commit(Sync); err != nil {
				return err.Error()
			}
			return memLog.String()

		case "checkpoint":
			if len(td.CmdArgs) < 2 {
				return "checkpoint <db> <dir> [restrict=(start-end, ...)] [minimal]"
			}
			var opts []CheckpointOption
			for _, arg := range td.CmdArgs[2:] {
				switch arg.Key {
				case "restrict":
					var spans []CheckpointSpan
					for _, v := range arg.Vals {
						splits := strings.SplitN(v, "-", 2)
						if len(splits) != 2 {
							return fmt.Sprintf("invalid restrict range %q", v)
						}
						spans = append(spans, CheckpointSpan{
							Start: []byte(splits[0]),
							End:   []byte(splits[1]),
						})
					}
					opts = append(opts, WithRestrictToSpans(spans))
				case "minimal":
					opts = append(opts, WithMinimalManifest())
				}
			}
			memLog.Reset()
			d := dbs[td.CmdArgs[0].String()]
			if err := d.Checkpoint(td.CmdArgs[1].String(), opts...); err != nil {
				return err.Error()
			}
			if td.HasArg("nondeterministic") {
				memLog.Reset()
				return ""
			}
			return memLog.String()

		case "ingest-and-excise":
			d := dbs[td.CmdArgs[0].String()]

			// Hacky but the command doesn't expect a db string. Get rid of it.
			td.CmdArgs = td.CmdArgs[1:]
			if err := runIngestAndExciseCmd(td, d); err != nil {
				return err.Error()
			}
			return ""

		case "build":
			d := dbs[td.CmdArgs[0].String()]

			// Hacky but the command doesn't expect a db string. Get rid of it.
			td.CmdArgs = td.CmdArgs[1:]
			if err := runBuildCmd(td, d, mem); err != nil {
				return err.Error()
			}
			return ""

		case "lsm":
			d := dbs[td.CmdArgs[0].String()]

			// Hacky but the command doesn't expect a db string. Get rid of it.
			td.CmdArgs = td.CmdArgs[1:]
			return runLSMCmd(td, d)

		case "compact":
			if len(td.CmdArgs) != 1 {
				return "compact <db>"
			}
			memLog.Reset()
			d := dbs[td.CmdArgs[0].String()]
			if err := d.Compact(context.Background(), nil, []byte("\xff"), false); err != nil {
				return err.Error()
			}
			d.TestOnlyWaitForCleaning()
			return memLog.String()

		case "print-backing":
			// Print the virtual backings in the version. Used to test whether the
			// checkpoint removed the backings correctly.
			if len(td.CmdArgs) != 1 {
				return "print-backing <db>"
			}
			d := dbs[td.CmdArgs[0].String()]
			d.mu.Lock()
			d.mu.versions.logLock()
			fileNums := d.mu.versions.latest.virtualBackings.DiskFileNums()
			d.mu.versions.logUnlock()
			d.mu.Unlock()

			var buf bytes.Buffer
			for _, f := range fileNums {
				buf.WriteString(fmt.Sprintf("%s\n", f.String()))
			}
			return buf.String()

		case "close":
			if len(td.CmdArgs) != 1 {
				return "close <db>"
			}
			d := dbs[td.CmdArgs[0].String()]
			require.NoError(t, d.Close())
			return ""

		case "flush":
			if len(td.CmdArgs) != 1 {
				return "flush <db>"
			}
			memLog.Reset()
			d := dbs[td.CmdArgs[0].String()]
			if err := d.Flush(); err != nil {
				return err.Error()
			}
			return memLog.String()

		case "list":
			if len(td.CmdArgs) != 1 {
				return "list <dir>"
			}
			paths, err := mem.List(td.CmdArgs[0].String())
			if err != nil {
				return err.Error()
			}
			sort.Strings(paths)
			return fmt.Sprintf("%s\n", strings.Join(paths, "\n"))

		case "open":
			if len(td.CmdArgs) < 1 {
				return "open <dir> [readonly]"
			}
			opts := makeOptions()
			require.NoError(t, parseDBOptionsArgs(opts, td.CmdArgs[1:]))

			memLog.Reset()
			dir := td.CmdArgs[0].String()
			if _, ok := dbs[dir]; ok {
				require.NoError(t, dbs[dir].Close())
				dbs[dir] = nil
			}

			d, err := Open(dir, opts)
			if err != nil {
				return err.Error()
			}
			dbs[dir] = d
			if len(dbs) == 1 && createOnShared {
				// This is the first db. Set a creator ID.
				if err := d.SetCreatorID(1); err != nil {
					return err.Error()
				}
			}
			waitForCompactionsAndTableStats(d)

			if td.HasArg("nondeterministic") {
				memLog.Reset()
				return ""
			}
			return memLog.String()

		case "scan":
			if len(td.CmdArgs) != 1 {
				return "scan <db>"
			}
			memLog.Reset()
			d := dbs[td.CmdArgs[0].String()]
			iter, _ := d.NewIter(nil)
			for valid := iter.First(); valid; valid = iter.Next() {
				memLog.Infof("%s %s", iter.Key(), iter.Value())
			}
			memLog.Infof(".")
			if err := iter.Close(); err != nil {
				memLog.Infof("%v\n", err)
			}
			return memLog.String()

		default:
			return fmt.Sprintf("unknown command: %s", td.Cmd)
		}
	})
}

func TestCopyCheckpointOptions(t *testing.T) {
	defer leaktest.AfterTest(t)()
	fs := vfs.NewMem()
	datadriven.RunTest(t, "testdata/copy_checkpoint_options", func(t *testing.T, td *datadriven.TestData) string {
		switch td.Cmd {
		case "copy":
			f, err := fs.Create("old", vfs.WriteCategoryUnspecified)
			require.NoError(t, err)
			_, err = io.WriteString(f, td.Input)
			require.NoError(t, err)
			require.NoError(t, f.Close())

			if err := copyCheckpointOptions(fs, "old", "new"); err != nil {
				return err.Error()
			}

			f, err = fs.Open("new")
			require.NoError(t, err)
			newFile, err := io.ReadAll(f)
			require.NoError(t, err)
			require.NoError(t, f.Close())
			return string(newFile)
		default:
			t.Fatalf("unrecognized command %q", td.Cmd)
			return ""
		}
	})
}

func TestCheckpoint(t *testing.T) {
	defer leaktest.AfterTest(t)()
	t.Run("shared=false", func(t *testing.T) {
		testCheckpointImpl(t, "testdata/checkpoint", false /* createOnShared */)
	})
	t.Run("shared=true", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skipf("skipped on windows")
		}
		testCheckpointImpl(t, "testdata/checkpoint_shared", true /* createOnShared */)
	})
}

func TestCheckpointCompaction(t *testing.T) {
	defer leaktest.AfterTest(t)()
	fs := vfs.NewMem()
	d, err := Open("", &Options{FS: fs, Logger: testutils.Logger{T: t}})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())

	var wg sync.WaitGroup
	wg.Go(func() {
		defer cancel()
		for i := 0; ctx.Err() == nil; i++ {
			if err := d.Set([]byte(fmt.Sprintf("key%06d", i)), nil, nil); err != nil {
				t.Error(err)
				return
			}
		}
	})
	wg.Go(func() {
		defer cancel()
		for ctx.Err() == nil {
			if err := d.Compact(t.Context(), []byte("key"), []byte("key999999"), false); err != nil {
				t.Error(err)
				return
			}
		}
	})
	check := make(chan string, 100)
	wg.Go(func() {
		defer cancel()
		defer close(check)
		for i := 0; ctx.Err() == nil && i < 50; i++ {
			dir := fmt.Sprintf("checkpoint%06d", i)
			if err := d.Checkpoint(dir); err != nil {
				t.Error(err)
				return
			}
			select {
			case <-ctx.Done():
				return
			case check <- dir:
			}
		}
	})
	wg.Go(func() {
		opts := &Options{FS: fs, Logger: testutils.Logger{T: t}}
		defer cancel()
		for dir := range check {
			d2, err := Open(dir, opts)
			if err != nil {
				t.Error(err)
				return
			}
			// Check the checkpoint has all the sstables that the manifest
			// claims it has.
			tableInfos, _ := d2.SSTables()
			for _, tables := range tableInfos {
				for _, tbl := range tables {
					if tbl.Virtual {
						continue
					}
					if _, err := fs.Stat(base.MakeFilepath(fs, dir, base.FileTypeTable, base.PhysicalTableDiskFileNum(tbl.FileNum))); err != nil {
						t.Error(err)
						return
					}
				}
			}
			if err := d2.Close(); err != nil {
				t.Error(err)
				return
			}
		}
	})
	<-ctx.Done()
	wg.Wait()
	require.NoError(t, d.Close())
}

func TestCheckpointFlushWAL(t *testing.T) {
	defer leaktest.AfterTest(t)()
	const checkpointPath = "checkpoints/checkpoint"
	fs := vfs.NewCrashableMem()
	opts := &Options{FS: fs, Logger: testutils.Logger{T: t}}
	key, value := []byte("key"), []byte("value")

	// Create a checkpoint from an unsynced DB.
	{
		d, err := Open("", opts)
		require.NoError(t, err)
		{
			wb := d.NewBatch()
			err = wb.Set(key, value, nil)
			require.NoError(t, err)
			err = d.Apply(wb, NoSync)
			require.NoError(t, err)
		}
		err = d.Checkpoint(checkpointPath, WithFlushedWAL())
		require.NoError(t, err)
		require.NoError(t, d.Close())
		fs = fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0})
	}

	// Check that the WAL has been flushed in the checkpoint.
	{
		files, err := fs.List(checkpointPath)
		require.NoError(t, err)
		hasLogFile := false
		for _, f := range files {
			info, err := fs.Stat(fs.PathJoin(checkpointPath, f))
			require.NoError(t, err)
			if strings.HasSuffix(f, ".log") {
				hasLogFile = true
				require.NotZero(t, info.Size())
			}
		}
		require.True(t, hasLogFile)
	}

	// Check that the checkpoint contains the expected data.
	{
		d, err := Open(checkpointPath, opts)
		require.NoError(t, err)
		iter, _ := d.NewIter(nil)
		require.True(t, iter.First())
		require.Equal(t, key, iter.Key())
		require.Equal(t, value, iter.Value())
		require.False(t, iter.Next())
		require.NoError(t, iter.Close())
		require.NoError(t, d.Close())
	}
}

// TestCheckpointNoVersionEdit tests a checkpoint taken after an Open that
// replays no WAL and makes no version edit, both with a clean manifest and with
// a torn trailing record that Open ignores.
func TestCheckpointNoVersionEdit(t *testing.T) {
	defer leaktest.AfterTest(t)()
	testCases := []struct {
		name string
		tail []byte
	}{
		{
			name: "clean",
		},
		{
			name: "partial-header",
			tail: []byte{0x01, 0x02, 0x03},
		},
		{
			name: "corrupt-record",
			tail: []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			const checkpointPath = "checkpoint"
			fs := vfs.NewMem()
			opts := &Options{FS: fs, Logger: testutils.Logger{T: t}}

			d, err := Open("db", opts)
			require.NoError(t, err)
			require.NoError(t, d.Set([]byte("key"), []byte("value"), Sync))
			require.NoError(t, d.Flush())
			require.NoError(t, d.Close())

			// Remove the WAL, as a crash that lost the creation of an empty WAL
			// would. The reopen then replays nothing: replaying a WAL is what
			// flushes and makes the first version edit after Open.
			files, err := fs.List("db")
			require.NoError(t, err)
			var manifestPath string
			for _, name := range files {
				if strings.HasSuffix(name, ".log") {
					require.NoError(t, fs.Remove(fs.PathJoin("db", name)))
				}
				if strings.HasPrefix(name, "MANIFEST-") {
					manifestPath = fs.PathJoin("db", name)
				}
			}
			require.NotEmpty(t, manifestPath)

			var validManifestSize int64
			{
				info, err := fs.Stat(manifestPath)
				require.NoError(t, err)
				validManifestSize = info.Size()
			}
			if len(tc.tail) > 0 {
				// Append a torn trailing record to the manifest. Open ignores it.
				f, err := fs.OpenReadWrite(manifestPath, vfs.WriteCategoryUnspecified)
				require.NoError(t, err)
				_, err = f.WriteAt(tc.tail, validManifestSize)
				require.NoError(t, err)
				require.NoError(t, f.Close())
			}

			d, err = Open("db", opts)
			require.NoError(t, err)
			require.Nil(t, d.mu.versions.manifest, "expected no version edit since open")
			require.Equal(t, uint64(validManifestSize), d.Metrics().private.manifestFileSize)

			require.NoError(t, d.Checkpoint(checkpointPath))
			require.NoError(t, d.Close())

			d, err = Open(checkpointPath, opts)
			require.NoError(t, err)
			v, closer, err := d.Get([]byte("key"))
			require.NoError(t, err)
			require.Equal(t, "value", string(v))
			require.NoError(t, closer.Close())
			require.NoError(t, d.Close())
		})
	}
}

func TestCheckpointManyFiles(t *testing.T) {
	defer leaktest.AfterTest(t)()
	if testing.Short() {
		t.Skip("skipping because of short flag")
	}
	const checkpointPath = "checkpoint"
	opts := &Options{
		FS:                          vfs.NewMem(),
		FormatMajorVersion:          internalFormatNewest,
		DisableAutomaticCompactions: true,
		Logger:                      testutils.Logger{T: t},
	}
	// Disable compression to speed up the test.
	opts.EnsureDefaults()
	for i := range opts.Levels {
		opts.Levels[i].Compression = func() *sstable.CompressionProfile { return sstable.NoCompression }
	}

	d, err := Open("", opts)
	require.NoError(t, err)
	defer d.Close()

	mkKey := func(x int) []byte {
		return []byte(fmt.Sprintf("key%06d", x))
	}
	// We want to test the case where the appended record with the excluded files
	// makes the manifest cross 32KB. This will happen for a range of values
	// around 450.
	n := 400 + rand.IntN(100)
	for i := 0; i < n; i++ {
		err := d.Set(mkKey(i), nil, nil)
		require.NoError(t, err)
		err = d.Flush()
		require.NoError(t, err)
	}
	err = d.Checkpoint(checkpointPath, WithRestrictToSpans([]CheckpointSpan{
		{
			Start: mkKey(0),
			End:   mkKey(10),
		},
	}))
	require.NoError(t, err)

	// Open the checkpoint and iterate through all the keys.
	{
		d, err := Open(checkpointPath, opts)
		require.NoError(t, err)
		iter, _ := d.NewIter(nil)
		require.True(t, iter.First())
		require.NoError(t, iter.Error())
		n := 1
		for iter.Next() {
			n++
		}
		require.NoError(t, iter.Error())
		require.NoError(t, iter.Close())
		require.NoError(t, d.Close())
		require.Equal(t, 10, n)
	}
}

func TestCheckpointMinimalManifest(t *testing.T) {
	defer leaktest.AfterTest(t)()
	if testing.Short() {
		t.Skip("skipping because of short flag")
	}

	opts := &Options{
		FS:                          vfs.NewMem(),
		FormatMajorVersion:          internalFormatNewest,
		DisableAutomaticCompactions: true,
		Logger:                      testutils.Logger{T: t},
	}
	opts.ValueSeparationPolicy = func() ValueSeparationPolicy {
		return ValueSeparationPolicy{
			Enabled:                true,
			MinimumSize:            8,
			MinimumMVCCGarbageSize: 8,
			MaxBlobReferenceDepth:  5,
		}
	}
	opts.EnsureDefaults()
	for i := range opts.Levels {
		opts.Levels[i].Compression = func() *sstable.CompressionProfile { return sstable.NoCompression }
	}

	d, err := Open("", opts)
	require.NoError(t, err)
	defer d.Close()

	// Write flushed data. Values crossing MinimumSize=8 exercise value
	// separation, so both included and excluded blob files are produced.
	mkKey := func(x int) []byte {
		return []byte(fmt.Sprintf("key%06d", x))
	}
	for i := 0; i < 100; i++ {
		val := bytes.Repeat([]byte("v"), i%32)
		require.NoError(t, d.Set(mkKey(i), val, nil))
		require.NoError(t, d.Flush())
	}

	// Mark one in-span table and one out-of-span table for compaction, so the
	// minimal manifest's TablesMarkedForCompaction filter has something to
	// drop when we take a restricted checkpoint below.
	markFilesForCompaction(t, d, mkKey(10))

	// Empty-WAL pair: LastSeqNum in the manifest is the sole source of the
	// reopened logSeqNum, since WAL replay has nothing to ratchet with. Also
	// NB: nextFileNum equality is incidental — no file numbers were allocated
	// after the last version edit.
	assertCheckpointsMatch(t, opts, d, "empty-wal-default", "empty-wal-minimal")

	// Write unflushed data with distinct keys and value bytes so a bug that
	// skipped WAL replay (e.g. wrong MinUnflushedLogNum) would show up as a
	// diff in the KV comparison.
	for i := 100; i < 200; i++ {
		val := bytes.Repeat([]byte("w"), i%32)
		require.NoError(t, d.Set(mkKey(i), val, nil))
	}
	assertCheckpointsMatch(t, opts, d, "default", "minimal")

	// Restricted checkpoint, exercising the exclusion filter.
	span := []CheckpointSpan{{Start: mkKey(0), End: mkKey(10)}}
	assertCheckpointsMatch(t, opts, d, "with-spans", "minimal-with-spans", WithRestrictToSpans(span))

	// Each minimal MANIFEST must contain exactly one snapshot record.
	for _, dir := range []string{"empty-wal-minimal", "minimal", "minimal-with-spans"} {
		rr, err := getManifestRecords(d.opts.FS, dir)
		require.NoError(t, err)
		require.Len(t, rr, 1, "checkpoint %s", dir)
	}
}

// TestCheckpointFlushableIngest is a regression test: a Checkpoint taken while
// there are pending flushable ingest entries in the memtable queue must copy
// the corresponding SSTable files to the checkpoint directory. Without the fix,
// opening the checkpoint would fail with:
//
//	pebble: error when opening flushable ingest files: file does not exist
func TestCheckpointFlushableIngest(t *testing.T) {
	mem := vfs.NewMem()
	require.NoError(t, mem.MkdirAll("ext", 0755))

	opts := &Options{
		FS:                          mem,
		FormatMajorVersion:          internalFormatNewest,
		DisableAutomaticCompactions: true,
		Logger:                      testutils.Logger{T: t},
	}
	d, err := Open("db", opts)
	require.NoError(t, err)

	// Write a key to the memtable. A subsequent ingest whose key range overlaps
	// with the memtable is taken along the flushable-ingest path instead of
	// forcing a synchronous flush, which is the scenario under test.
	require.NoError(t, d.Set([]byte("b"), []byte("memtable"), Sync))

	// Build a small SSTable in the external directory containing the same key.
	sstPath := "ext/foo.sst"
	f, err := mem.Create(sstPath, vfs.WriteCategoryUnspecified)
	require.NoError(t, err)
	w := sstable.NewWriter(objstorageprovider.NewFileWritable(f), d.opts.MakeWriterOptions(0, d.TableFormat()))
	require.NoError(t, w.Set([]byte("b"), []byte("ingested")))
	require.NoError(t, w.Close())

	// Prevent automatic flushes from draining the flushable queue before we
	// can verify the ingestedFlushable and take a checkpoint.
	// DisableAutomaticCompactions does not disable flushes.
	d.mu.Lock()
	d.mu.compact.flushing = true
	d.mu.Unlock()

	// Ingest the SSTable. Because it overlaps with the memtable key "b", it is
	// added to the flushable queue as an ingestedFlushable rather than being
	// placed directly into L0.
	require.NoError(t, d.Ingest(context.Background(), []string{sstPath}))

	// Confirm that the ingest went through the flushable path.
	d.mu.Lock()
	var hasFlushableIngest bool
	for _, entry := range d.mu.mem.queue {
		if _, ok := entry.flushable.(*ingestedFlushable); ok {
			hasFlushableIngest = true
			break
		}
	}
	d.mu.Unlock()
	require.True(t, hasFlushableIngest, "expected ingest to be enqueued as a flushable ingest")

	// Checkpoint without flushing first. The checkpoint must copy the
	// ingestedFlushable SSTable files so that WAL replay on open succeeds.
	require.NoError(t, d.Checkpoint("checkpoint"))
	// Checkpoint with minimal manifest.
	require.NoError(t, d.Checkpoint("minimal", WithMinimalManifest()))

	// Re-enable flushing so Close does not deadlock.
	d.mu.Lock()
	d.mu.compact.flushing = false
	d.mu.Unlock()

	require.NoError(t, d.Close())

	validate := func(dir string) {
		// Opening the checkpoint previously failed with:
		//   pebble: error when opening flushable ingest files: file does not exist
		d2, err := Open(dir, &Options{
			FS:                 mem,
			FormatMajorVersion: internalFormatNewest,
			Logger:             testutils.Logger{T: t},
		})
		require.NoError(t, err)
		defer func() { require.NoError(t, d2.Close()) }()

		// The ingested value (higher sequence number) should shadow the memtable
		// value for key "b".
		val, closer, err := d2.Get([]byte("b"))
		require.NoError(t, err)
		require.Equal(t, []byte("ingested"), val)
		closer.Close()
	}
	validate("checkpoint")
	validate("minimal")
}

type checkpointContents struct {
	kvs                 []string
	comparerName        string
	minUnflushedLogNum  base.DiskFileNum
	nextFileNum         uint64
	logSeqNum           base.SeqNum
	tables              []string
	virtualBackings     []string
	blobFiles           []string
	markedForCompaction []string
}

// getCheckpointContents extracts data and file metadata from a checkpoint
// to support checkpoint equality comparison.
func getCheckpointContents(dir string, opts *Options) (checkpointContents, error) {
	// Open in read-only mode to avoid mutating checkpoint on-disk state.
	roOpts := *opts
	roOpts.ReadOnly = true
	ckDB, err := Open(dir, &roOpts)
	if err != nil {
		return checkpointContents{}, err
	}
	defer ckDB.Close()

	iter, err := ckDB.NewIter(nil)
	if err != nil {
		return checkpointContents{}, err
	}
	defer iter.Close()

	var result checkpointContents
	for iter.First(); iter.Valid(); iter.Next() {
		result.kvs = append(result.kvs, fmt.Sprintf("%s=%s", iter.Key(), iter.Value()))
	}
	if err := iter.Error(); err != nil {
		return result, err
	}

	ckDB.mu.Lock()
	defer ckDB.mu.Unlock()
	v := ckDB.mu.versions.currentVersion()
	result.comparerName = ckDB.opts.Comparer.Name
	result.minUnflushedLogNum = ckDB.mu.versions.minUnflushedLogNum
	result.nextFileNum = ckDB.mu.versions.nextFileNum.Load()
	result.logSeqNum = ckDB.mu.versions.logSeqNum.Load()

	for level, lm := range v.Levels {
		for meta := range lm.All() {
			id := fmt.Sprintf("L%d.%s", level, meta.TableNum)
			result.tables = append(result.tables, id)
		}
	}
	for backing := range ckDB.mu.versions.latest.virtualBackings.All() {
		result.virtualBackings = append(result.virtualBackings, backing.DiskFileNum.String())
	}
	sort.Strings(result.virtualBackings)
	for meta := range v.BlobFiles.All() {
		result.blobFiles = append(result.blobFiles, meta.FileID.String())
	}
	sort.Strings(result.blobFiles)
	for meta, level := range v.MarkedForCompaction.Ascending() {
		result.markedForCompaction = append(result.markedForCompaction,
			fmt.Sprintf("L%d.%s", level, meta.TableNum))
	}
	sort.Strings(result.markedForCompaction)

	return result, nil
}

func assertCheckpointsMatch(
	t *testing.T, opts *Options, d *DB, defaultDir, minimalDir string, extra ...CheckpointOption,
) {
	require.NoError(t, d.Checkpoint(defaultDir, extra...))
	require.NoError(t, d.Checkpoint(minimalDir, append(extra, WithMinimalManifest())...))
	expected, err := getCheckpointContents(defaultDir, opts)
	require.NoError(t, err)
	actual, err := getCheckpointContents(minimalDir, opts)
	require.NoError(t, err)
	require.Equal(t, expected, actual)
}

// getManifestRecords reads all MANIFEST records from a checkpoint dir.
func getManifestRecords(fs vfs.FS, dir string) ([]manifest.VersionEdit, error) {
	files, err := fs.List(dir)
	if err != nil {
		return nil, err
	}
	var result []manifest.VersionEdit
	for _, filename := range files {
		fileType, _, ok := base.ParseFilename(fs, filename)
		if !ok || fileType != base.FileTypeManifest {
			continue
		}
		ves, err := readManifestFile(fs.PathJoin(dir, filename), fs)
		if err != nil {
			return nil, err
		}
		result = append(result, ves...)
	}
	return result, nil
}

// readManifestFile reads all VersionEdits from a single MANIFEST file.
func readManifestFile(path string, fs vfs.FS) ([]manifest.VersionEdit, error) {
	f, err := fs.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var result []manifest.VersionEdit
	rr := record.NewReader(f, 0 /* logNum */)
	for {
		r, err := rr.Next()
		if err == io.EOF {
			return result, nil
		}
		if err != nil {
			return nil, err
		}
		var ve manifest.VersionEdit
		if err := ve.Decode(r); err != nil {
			return nil, err
		}
		result = append(result, ve)
	}
}

// markFilesForCompaction marks one table whose smallest key is < splitKey and one
// whose smallest key is >= splitKey for compaction. Used to give the minimal
// manifest's TablesMarkedForCompaction filter something to drop.
func markFilesForCompaction(t *testing.T, d *DB, splitKey []byte) {
	d.mu.Lock()
	defer d.mu.Unlock()
	require.NoError(t, d.markFilesForCompactionLocked(func(v *manifest.Version) (bool, [numLevels][]*manifest.TableMetadata, error) {
		var files [numLevels][]*manifest.TableMetadata
		var below, above *manifest.TableMetadata
		var belowLevel, aboveLevel int
		for level, lm := range v.Levels {
			for meta := range lm.All() {
				if bytes.Compare(meta.Smallest().UserKey, splitKey) < 0 {
					if below == nil {
						below, belowLevel = meta, level
					}
				} else if above == nil {
					above, aboveLevel = meta, level
				}
			}
		}
		require.NotNil(t, below)
		require.NotNil(t, above)
		files[belowLevel] = append(files[belowLevel], below)
		files[aboveLevel] = append(files[aboveLevel], above)
		return true, files, nil
	}))
}

// TestCheckpointBatchBeforeIngest verifies that Checkpoint flushes buffered WAL
// records below its captured visibleSeqNum so a batch committed with NoSync
// before an ingest is not omitted when the checkpoint includes the ingest.
func TestCheckpointBatchBeforeIngest(t *testing.T) {
	defer leaktest.AfterTest(t)()

	type gate struct {
		armed   atomic.Bool
		fired   atomic.Bool
		reached chan struct{}
		release chan struct{}
		once    sync.Once
	}
	newGate := func() *gate {
		return &gate{reached: make(chan struct{}), release: make(chan struct{})}
	}
	hold := func(g *gate) {
		if g.armed.Load() && g.fired.CompareAndSwap(false, true) {
			close(g.reached)
			<-g.release
		}
	}
	openGate := func(g *gate) { g.once.Do(func() { close(g.release) }) }

	logSync, logWrite, manifestSync := newGate(), newGate(), newGate()
	fs := errorfs.Wrap(vfs.NewMem(), errorfs.InjectorFunc(func(op errorfs.Op) error {
		if !strings.HasPrefix(op.Path, "db/") {
			return nil
		}
		isSync := op.Kind == errorfs.OpFileSync || op.Kind == errorfs.OpFileSyncData || op.Kind == errorfs.OpFileSyncTo
		switch {
		case isSync && strings.HasSuffix(op.Path, ".log"):
			hold(logSync)
		case op.Kind == errorfs.OpFileWrite && strings.HasSuffix(op.Path, ".log"):
			hold(logWrite)
		case isSync && strings.Contains(op.Path, "MANIFEST"):
			hold(manifestSync)
		}
		return nil
	}))

	opts := &Options{
		FS:                          fs,
		FormatMajorVersion:          internalFormatNewest,
		DisableAutomaticCompactions: true,
		Logger:                      testutils.Logger{T: t},
	}
	d, err := Open("db", opts)
	require.NoError(t, err)
	defer func() { require.NoError(t, d.Close()) }()

	// Build an external SSTable that does not overlap the memtable so Ingest
	// applies directly to the LSM via a MANIFEST edit.
	f, err := fs.Create("ext.sst", vfs.WriteCategoryUnspecified)
	require.NoError(t, err)
	w := sstable.NewWriter(objstorageprovider.NewFileWritable(f), d.opts.MakeWriterOptions(0, d.TableFormat()))
	require.NoError(t, w.Set([]byte("z"), []byte("ingested")))
	require.NoError(t, w.Close())
	require.NoError(t, d.Set([]byte("a"), []byte("synced"), Sync))

	var wg sync.WaitGroup
	defer wg.Wait()
	defer openGate(logWrite)
	defer openGate(manifestSync)
	defer openGate(logSync)

	// 1. Start Checkpoint with WithFlushedWAL and hold its initial WAL sync.
	logSync.armed.Store(true)
	ckptErr := make(chan error, 1)
	wg.Go(func() { ckptErr <- d.Checkpoint("ckpt", WithFlushedWAL()) })
	<-logSync.reached

	// 2. Commit a NoSync batch; it is published while its WAL record stays
	// queued behind the held sync.
	require.NoError(t, d.Set([]byte("k"), []byte("v"), NoSync))

	// 3. Start an ingest sequenced after k and hold its MANIFEST sync while it
	// holds the manifest lock.
	manifestSync.armed.Store(true)
	ingestErr := make(chan error, 1)
	wg.Go(func() { ingestErr <- d.Ingest(t.Context(), []string{"ext.sst"}) })
	<-manifestSync.reached

	// 4. Release the initial WAL sync and hold the subsequent WAL write that
	// carries k's record, then wait for Checkpoint to block on the manifest lock.
	logWrite.armed.Store(true)
	openGate(logSync)
	<-logWrite.reached
	require.Eventually(t, func() bool {
		d.mu.Lock()
		defer d.mu.Unlock()
		return d.mu.fileDeletions.disableCount > 0
	}, 10*time.Second, 100*time.Microsecond)

	// 5. Let the ingest finish. Checkpoint captures the version with z and
	// visibleSeqNum above both k and z, and must wait for k's WAL write before
	// copying the WAL.
	openGate(manifestSync)
	require.NoError(t, <-ingestErr)
	select {
	case err = <-ckptErr:
	case <-time.After(10 * time.Millisecond):
		openGate(logWrite)
		err = <-ckptErr
	}
	require.NoError(t, err)
	openGate(logWrite)

	ck, err := Open("ckpt", &Options{
		FS:       fs,
		ReadOnly: true,
		Logger:   testutils.Logger{T: t},
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, ck.Close()) }()

	for _, kv := range []struct{ k, v string }{
		{"a", "synced"},
		{"k", "v"},
		{"z", "ingested"},
	} {
		val, closer, err := ck.Get([]byte(kv.k))
		require.NoError(t, err, "key %s", kv.k)
		require.Equal(t, kv.v, string(val))
		require.NoError(t, closer.Close())
	}
}
