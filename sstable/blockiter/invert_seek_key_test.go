// Copyright 2026 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package blockiter_test

import (
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/cockroachkvs"
	"github.com/cockroachdb/pebble/sstable/blockiter"
	"github.com/stretchr/testify/require"
)

// TestInvertSeekKeyRandomized checks InvertSeekKey against the comparer. For
// random synthetic prefixes, stored keys and seek keys, a seek key that inverts
// must order against every stored key the way it orders against the
// corresponding surfaced key, and one that does not must order before (or
// after) every surfaced key. The synthetic prefix may or may not be a valid key
// prefix on its own.
//
// Keys are cockroachkvs keys, whose suffixes do not sort bytewise. They are
// built from a small alphabet that includes the 0x00 sentinel, so seek keys
// whose prefix is a strict byte prefix of the synthetic prefix, but whose bytes
// continue past it, are common.
func TestInvertSeekKeyRandomized(t *testing.T) {
	seed := uint64(time.Now().UnixNano())
	t.Logf("seed: %d", seed)
	rng := rand.New(rand.NewPCG(0, seed))
	cmp := cockroachkvs.Comparer.Compare
	split := cockroachkvs.Comparer.Split

	alphabet := []byte{0x00, 0x01, 0x09, 'a', 0xff}
	randBytes := func(minLen, maxLen int) []byte {
		b := make([]byte, minLen+rng.IntN(maxLen-minLen+1))
		for i := range b {
			b[i] = alphabet[rng.IntN(len(alphabet))]
		}
		return b
	}
	randKey := func(roachKey []byte) []byte {
		var wallTime uint64
		for range 8 {
			wallTime = wallTime<<8 | uint64(alphabet[rng.IntN(len(alphabet))])
		}
		switch rng.IntN(3) {
		case 0:
			return cockroachkvs.EncodeMVCCKey(nil, roachKey, 0, 0)
		case 1:
			return cockroachkvs.EncodeMVCCKey(nil, roachKey, wallTime, 0)
		default:
			return cockroachkvs.EncodeMVCCKey(nil, roachKey, wallTime, rng.Uint32())
		}
	}
	sign := func(c int) int { return min(max(c, -1), 1) }

	for range 2000 {
		sp := blockiter.SyntheticPrefix(randBytes(1, 4))
		stored := make([][]byte, 10)
		for i := range stored {
			stored[i] = randKey(randBytes(1, 3))
		}
		for range 20 {
			// The seek key's roach key starts with a random-length byte prefix of
			// the synthetic prefix.
			roachKey := append(slices.Clone(sp[:rng.IntN(len(sp)+1)]), randBytes(0, 3)...)
			if len(roachKey) == 0 {
				roachKey = randBytes(1, 2)
			}
			seek := randKey(roachKey)
			if split(seek) == len(sp) {
				// The seek key's prefix is exactly the synthetic prefix. Removing it
				// would leave a key with an empty prefix, which cockroachkvs cannot
				// represent.
				continue
			}
			inverted, c := sp.InvertSeekKey(seek, split)
			if c == 0 {
				require.NotNil(t, inverted)
				// The inverted key must be a valid key: cockroachkvs validates it.
				require.Positive(t, split(inverted), "inverted %x of %x has an empty prefix", inverted, seek)
			} else {
				require.Nil(t, inverted)
			}
			for _, k := range stored {
				surfaced := sp.Apply(k)
				want := sign(cmp(seek, surfaced))
				if c == 0 {
					require.Equal(t, want, sign(cmp(inverted, k)),
						"%q: seek %x (inverted %x) vs stored %x (surfaced %x)",
						sp, seek, inverted, k, surfaced)
				} else {
					require.Equal(t, c, want,
						"%q: seek %x vs surfaced %x", sp, seek, surfaced)
				}
			}
		}
	}
}
