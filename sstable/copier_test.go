// Copyright 2024 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package sstable

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"testing"

	"github.com/cockroachdb/datadriven"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/internal/base"
	"github.com/cockroachdb/pebble/internal/cache"
	"github.com/cockroachdb/pebble/internal/sstableinternal"
	"github.com/cockroachdb/pebble/internal/testkeys"
	"github.com/cockroachdb/pebble/objstorage"
	"github.com/cockroachdb/pebble/objstorage/objstorageprovider"
	"github.com/cockroachdb/pebble/sstable/block"
	"github.com/cockroachdb/pebble/sstable/blockiter"
	"github.com/cockroachdb/pebble/sstable/colblk"
	"github.com/cockroachdb/pebble/sstable/tablefilters/bloom"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/stretchr/testify/require"
)

func TestCopySpan(t *testing.T) {
	fs := vfs.NewMem()
	blockCache := cache.New(2 << 20 /* 1 MB */)
	defer blockCache.Unref()
	cacheHandle := blockCache.NewHandle()
	defer cacheHandle.Close()
	fileNameToNum := make(map[string]base.FileNum)
	nextFileNum := base.FileNum(1)
	keySchema := colblk.DefaultKeySchema(testkeys.Comparer, 16)

	getReader := func(d *datadriven.TestData) (*Reader, error) {
		f, err := fs.Open(d.CmdArgs[0].Key)
		if err != nil {
			return nil, err
		}
		readable, err := objstorage.NewSimpleReadable(f)
		if err != nil {
			return nil, err
		}

		rOpts := ReaderOptions{
			FilterDecoders: []base.TableFilterDecoder{bloom.Decoder},
			ReaderOptions: block.ReaderOptions{
				CacheOpts: sstableinternal.CacheOptions{
					CacheHandle: cacheHandle,
					FileNum:     base.DiskFileNum(fileNameToNum[d.CmdArgs[0].Key]),
				},
			},
			Comparer:   testkeys.Comparer,
			KeySchemas: KeySchemas{keySchema.Name: &keySchema},
		}
		r, err := NewReader(context.TODO(), readable, rOpts)
		if err != nil {
			return nil, errors.CombineErrors(err, readable.Close())
		}
		return r, nil
	}

	datadriven.RunTest(t, "testdata/copy_span", func(t *testing.T, d *datadriven.TestData) string {
		switch d.Cmd {
		case "build":
			// Build an sstable from the specified keys
			f, err := fs.Create(d.CmdArgs[0].Key, vfs.WriteCategoryUnspecified)
			if err != nil {
				return err.Error()
			}
			fileNameToNum[d.CmdArgs[0].Key] = nextFileNum
			nextFileNum++
			tableFormat := TableFormatMax

			writerOpts := WriterOptions{
				BlockSize:   1,
				TableFormat: tableFormat,
				Comparer:    testkeys.Comparer,
				KeySchema:   &keySchema,
			}
			if err := ParseWriterOptions(&writerOpts, d.CmdArgs[1:]...); err != nil {
				t.Fatal(err)
			}
			w := NewWriter(objstorageprovider.NewFileWritable(f), writerOpts)
			if err := ParseTestSST(w.rw, d.Input, nil /* bv */); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				return err.Error()
			}

			return ""

		case "iter":
			// Iterate over the specified sstable
			var start, end []byte
			for _, arg := range d.CmdArgs[1:] {
				switch arg.Key {
				case "start":
					start = []byte(arg.FirstVal(t))
				case "end":
					end = []byte(arg.FirstVal(t))
				}
			}

			r, err := getReader(d)
			if err != nil {
				return err.Error()
			}
			defer r.Close()
			iter, err := r.NewIter(blockiter.NoTransforms, start, end, AssertNoBlobHandles)
			if err != nil {
				return err.Error()
			}
			defer iter.Close()
			var result strings.Builder
			for kv := iter.First(); kv != nil; kv = iter.Next() {
				fmt.Fprintf(&result, "%s: %s\n", kv.K, kv.InPlaceValue())
			}
			return result.String()

		case "copy-span":
			// Copy a span from one sstable to another
			if len(d.CmdArgs) < 4 {
				t.Fatalf("expected input sstable, output sstable, start and end keys")
			}

			inputFile := d.CmdArgs[0].Key
			outputFile := d.CmdArgs[1].Key
			start := base.ParseInternalKey(d.CmdArgs[2].String())
			end := base.ParseInternalKey(d.CmdArgs[3].String())
			wOpts := WriterOptions{
				Comparer:  testkeys.Comparer,
				KeySchema: &keySchema,
			}
			if err := ParseWriterOptions(&wOpts, d.CmdArgs[4:]...); err != nil {
				t.Fatal(err)
			}

			output, err := fs.Create(outputFile, vfs.WriteCategoryUnspecified)
			if err != nil {
				return err.Error()
			}
			writable := objstorageprovider.NewFileWritable(output)
			fileNameToNum[outputFile] = nextFileNum
			nextFileNum++

			r, err := getReader(d)
			if err != nil {
				return err.Error()
			}
			defer r.Close()

			// CopySpan closes readable but not reader. We need to open a new readable for it.
			f2, err := fs.Open(inputFile)
			if err != nil {
				t.Fatalf("failed to open sstable: %v", err)
			}
			readable2, err := objstorage.NewSimpleReadable(f2)
			if err != nil {
				return err.Error()
			}
			size, err := CopySpan(context.TODO(), readable2, r, 0 /* level */, writable, wOpts, start, end)
			if err != nil {
				return err.Error()
			}
			return fmt.Sprintf("copied %d bytes", size)

		case "describe":
			r, err := getReader(d)
			if err != nil {
				return err.Error()
			}
			defer r.Close()
			l, err := r.Layout()
			if err != nil {
				return err.Error()
			}
			return l.Describe(false /* verbose */, r, nil)

		case "props":
			r, err := getReader(d)
			if err != nil {
				return err.Error()
			}
			defer r.Close()
			props, err := r.ReadPropertiesBlock(context.TODO(), nil)
			if err != nil {
				return err.Error()
			}
			return props.String()

		default:
			t.Fatalf("unknown command: %s", d.Cmd)
			return ""
		}
	})
}

// TestCopySpanAllocationsPerBlock checks that the bytes CopySpan allocates
// grow with the number of blocks copied, not with a fixed buffer per read.
// Caching every other block forces one read per uncached block.
func TestCopySpanAllocationsPerBlock(t *testing.T) {
	ctx := context.Background()
	keySchema := colblk.DefaultKeySchema(testkeys.Comparer, 16)
	key := func(i int) []byte { return []byte(fmt.Sprintf("k%06d", i)) }

	// copyBytes builds a table with one key per block, caches every other
	// block, and returns the bytes allocated by one CopySpan over all of it.
	copyBytes := func(t *testing.T, format TableFormat, n int) uint64 {
		fs := vfs.NewMem()
		blockCache := cache.New(64 << 20)
		defer blockCache.Unref()
		cacheHandle := blockCache.NewHandle()
		defer cacheHandle.Close()

		wOpts := WriterOptions{
			BlockSize:   1,
			TableFormat: format,
			Comparer:    testkeys.Comparer,
			KeySchema:   &keySchema,
		}
		f, err := fs.Create("in", vfs.WriteCategoryUnspecified)
		require.NoError(t, err)
		w := NewWriter(objstorageprovider.NewFileWritable(f), wOpts)
		for i := range n {
			require.NoError(t, w.Set(key(i), []byte("value")))
		}
		require.NoError(t, w.Close())

		open := func() objstorage.Readable {
			f, err := fs.Open("in")
			require.NoError(t, err)
			readable, err := objstorage.NewSimpleReadable(f)
			require.NoError(t, err)
			return readable
		}
		r, err := NewReader(ctx, open(), ReaderOptions{
			ReaderOptions: block.ReaderOptions{
				CacheOpts: sstableinternal.CacheOptions{CacheHandle: cacheHandle, FileNum: 1},
			},
			Comparer:   testkeys.Comparer,
			KeySchemas: KeySchemas{keySchema.Name: &keySchema},
		})
		require.NoError(t, err)
		defer r.Close()
		iter, err := r.NewIter(blockiter.NoTransforms, nil, nil, AssertNoBlobHandles)
		require.NoError(t, err)
		for i := 0; i < n; i += 2 {
			require.NotNil(t, iter.SeekGE(key(i), base.SeekGEFlagsNone))
		}
		require.NoError(t, iter.Close())

		out, err := fs.Create("out", vfs.WriteCategoryUnspecified)
		require.NoError(t, err)
		input := open()
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		_, err = CopySpan(ctx, input, r, 0, objstorageprovider.NewFileWritable(out), wOpts,
			base.MakeInternalKey(key(0), base.SeqNumMax, base.InternalKeyKindSet),
			base.MakeInternalKey(key(n), base.SeqNumMax, base.InternalKeyKindSet))
		runtime.ReadMemStats(&after)
		require.NoError(t, err)
		return after.TotalAlloc - before.TotalAlloc
	}

	for format := TableFormatPebblev3; format <= TableFormatMax; format++ {
		t.Run(format.String(), func(t *testing.T) {
			const small, large = 64, 512
			perBlock := (copyBytes(t, format, large) - copyBytes(t, format, small)) / (large - small)
			// Each block holds one small key, so copying it costs a few KB
			// (about 20 KB under -race), well under a 256 KiB read buffer per
			// uncached block.
			require.Less(t, perBlock, uint64(64<<10))
		})
	}
}
