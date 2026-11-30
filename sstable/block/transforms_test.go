// Copyright 2024 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package block

import (
	"testing"

	"github.com/cockroachdb/pebble/internal/testkeys"
	"github.com/stretchr/testify/require"
)

func TestIterTransforms(t *testing.T) {
	require.True(t, NoTransforms.NoTransforms())
	var transforms IterTransforms
	require.True(t, transforms.NoTransforms())
	require.True(t, transforms.SyntheticPrefixAndSuffix.IsUnset())
	transforms.SyntheticPrefixAndSuffix = MakeSyntheticPrefixAndSuffix([]byte{}, []byte{})
	require.True(t, transforms.SyntheticPrefixAndSuffix.IsUnset())
	require.True(t, transforms.NoTransforms())
	transforms.HideObsoletePoints = true
	require.False(t, transforms.NoTransforms())

	transforms = NoTransforms
	transforms.SyntheticSeqNum = 123
	require.False(t, transforms.NoTransforms())

	transforms = NoTransforms
	transforms.SyntheticPrefixAndSuffix = MakeSyntheticPrefixAndSuffix([]byte{1}, []byte{})
	require.False(t, transforms.NoTransforms())

	transforms = NoTransforms
	transforms.SyntheticPrefixAndSuffix = MakeSyntheticPrefixAndSuffix([]byte{}, []byte{1})
	require.False(t, transforms.NoTransforms())
}

func TestSyntheticPrefixInvertSeekKey(t *testing.T) {
	split := func(k []byte) int {
		n := testkeys.Comparer.Split(k)
		if n == 0 {
			t.Errorf("Split(%q) of a key with an empty prefix", k)
		}
		return n
	}
	sp := SyntheticPrefix("dst/")
	for _, tc := range []struct {
		key, want string
		cmp       int
	}{
		{"dst/k", "k", 0},
		{"dst/k@5", "k@5", 0},
		{"dst/@5", "@5", 0},
		{"ds", "", -1},
		{"a@5", "", -1},
		{"dst0", "", 1},
		{"z@5", "", 1},
	} {
		got, cmp := sp.InvertSeekKey([]byte(tc.key), split)
		require.Equal(t, tc.cmp, cmp, "%q", tc.key)
		require.Equal(t, tc.want, string(got), "%q", tc.key)
	}

	// Only the seek key's prefix is compared against the synthetic prefix: a
	// comparer may order suffixes by something other than their bytes. With
	// suffixLenSplit, the last byte of a key is the length of its suffix
	// (including that byte), as with cockroachkvs.
	suffixLenSplit := func(k []byte) int { return len(k) - int(k[len(k)-1]) }
	// The seek key has prefix "a\x00" and suffix "\x05\x02".
	const seekKey = "a\x00\x05\x02"
	for _, tc := range []struct {
		sp        SyntheticPrefix
		key, want string
		cmp       int
	}{
		// The key's prefix is a strict byte prefix of the synthetic prefix, and
		// its suffix bytes sort after the rest of the synthetic prefix.
		{sp: SyntheticPrefix("a\x00\x01"), key: seekKey, cmp: -1},
		// The key's prefix is a strict byte prefix of the synthetic prefix, and
		// its suffix bytes match the rest of the synthetic prefix.
		{sp: SyntheticPrefix("a\x00\x05"), key: seekKey, cmp: -1},
		// The key's prefix is the synthetic prefix.
		{sp: SyntheticPrefix("a\x00"), key: seekKey, want: "\x05\x02"},
		// The key's prefix extends past the synthetic prefix.
		{sp: SyntheticPrefix("a\x00"), key: "a\x00b\x05\x02", want: "b\x05\x02"},
	} {
		got, cmp := tc.sp.InvertSeekKey([]byte(tc.key), suffixLenSplit)
		require.Equal(t, tc.cmp, cmp, "%q: %q", tc.sp, tc.key)
		require.Equal(t, tc.want, string(got), "%q: %q", tc.sp, tc.key)
	}
}

func TestFragmentIterTransforms(t *testing.T) {
	require.True(t, NoFragmentTransforms.NoTransforms())
	var transforms FragmentIterTransforms
	require.True(t, transforms.NoTransforms())
	require.True(t, transforms.SyntheticPrefixAndSuffix.IsUnset())
	transforms.SyntheticPrefixAndSuffix = MakeSyntheticPrefixAndSuffix([]byte{}, []byte{})
	require.True(t, transforms.SyntheticPrefixAndSuffix.IsUnset())
	require.True(t, transforms.NoTransforms())

	transforms.SyntheticSeqNum = 123
	require.False(t, transforms.NoTransforms())

	transforms = NoFragmentTransforms
	transforms.SyntheticPrefixAndSuffix = MakeSyntheticPrefixAndSuffix([]byte{1}, []byte{})
	require.False(t, transforms.NoTransforms())

	transforms = NoFragmentTransforms
	transforms.SyntheticPrefixAndSuffix = MakeSyntheticPrefixAndSuffix([]byte{}, []byte{1})
	require.False(t, transforms.NoTransforms())
}

func TestSyntheticPrefixAndSuffix(t *testing.T) {
	var ps SyntheticPrefixAndSuffix

	require.True(t, ps.IsUnset())
	require.False(t, ps.HasPrefix())
	require.Nil(t, ps.Prefix())
	require.Zero(t, ps.PrefixLen())
	require.False(t, ps.HasSuffix())
	require.Zero(t, ps.SuffixLen())
	require.Nil(t, ps.Suffix())

	ps = MakeSyntheticPrefixAndSuffix([]byte("some-prefix"), []byte("suffix"))
	require.False(t, ps.IsUnset())
	require.True(t, ps.HasPrefix())
	require.Equal(t, uint32(11), ps.PrefixLen())
	require.Equal(t, "some-prefix", string(ps.Prefix()))
	require.True(t, ps.HasSuffix())
	require.Equal(t, uint32(6), ps.SuffixLen())
	require.Equal(t, "suffix", string(ps.Suffix()))

	ps = MakeSyntheticPrefixAndSuffix([]byte("some-prefix"), []byte{})
	require.False(t, ps.IsUnset())
	require.True(t, ps.HasPrefix())
	require.Equal(t, uint32(11), ps.PrefixLen())
	require.Equal(t, "some-prefix", string(ps.Prefix()))
	require.False(t, ps.HasSuffix())
	require.Zero(t, ps.SuffixLen())
	require.Nil(t, ps.Suffix())

	ps = MakeSyntheticPrefixAndSuffix([]byte("some-prefix"), []byte("suffix"))
	ps = ps.RemoveSuffix()
	require.False(t, ps.IsUnset())
	require.True(t, ps.HasPrefix())
	require.Equal(t, "some-prefix", string(ps.Prefix()))
	require.False(t, ps.HasSuffix())
	require.Zero(t, ps.SuffixLen())
	require.Nil(t, ps.Suffix())

	ps = MakeSyntheticPrefixAndSuffix([]byte{}, []byte("suffix"))
	require.False(t, ps.IsUnset())
	require.False(t, ps.HasPrefix())
	require.Zero(t, ps.PrefixLen())
	require.Nil(t, ps.Prefix())
	require.True(t, ps.HasSuffix())
	require.Equal(t, uint32(6), ps.SuffixLen())
	require.Equal(t, "suffix", string(ps.Suffix()))

	require.True(t, ps.RemoveSuffix().IsUnset())
}
