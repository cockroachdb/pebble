// Copyright 2026 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package rowblk

import (
	"bytes"
	"testing"

	"github.com/cockroachdb/pebble/internal/base"
	"github.com/cockroachdb/pebble/sstable/blockiter"
	"github.com/stretchr/testify/require"
)

// TestInitCorruptFirstKeySharedLenReturnsError simulates a corrupt row block
// whose buffer was reused from a pool without being zeroed. The restart-count
// trailer is intact, so Init passes the restart-count check, but the first
// entry claims a non-zero shared key prefix, which is invalid for the first
// key in a block. This must surface as a corruption error, not a panic: Init
// runs on background compaction goroutines where a panic crashes the process.
func TestInitCorruptFirstKeySharedLenReturnsError(t *testing.T) {
	// Dirty backing buffer, mimicking stale bytes left by a previous block
	// decompression in a BufferPool.
	dirty := bytes.Repeat([]byte{0xab}, 64)
	blk := dirty[:19]
	copy(blk, []byte{
		// First entry: shared=1 (invalid for the first key), unshared=8,
		// value length=0.
		0x01, 0x08, 0x00,
		// 8-byte internal key trailer: kind=Set, seqnum=0.
		0x01, 0, 0, 0, 0, 0, 0, 0,
	})
	// Restart array: one restart at offset 0, then numRestarts=1 (both
	// little-endian uint32). This is the part the restart-count check reads.
	copy(blk[11:], []byte{0, 0, 0, 0, 1, 0, 0, 0})

	i := &Iter{}
	var err error
	require.NotPanics(t, func() {
		err = i.Init(
			base.DefaultComparer.Compare,
			base.DefaultComparer.ComparePointSuffixes,
			base.DefaultComparer.Split,
			blk,
			blockiter.Transforms{},
		)
	})
	require.Error(t, err)
	require.True(t, base.IsCorruptionError(err), "expected corruption error, got %v", err)
}
