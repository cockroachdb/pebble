// Copyright 2025 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package valsep

import (
	"github.com/cockroachdb/pebble/internal/base"
	"github.com/cockroachdb/pebble/internal/manifest"
	"github.com/cockroachdb/pebble/objstorage"
	"github.com/cockroachdb/pebble/sstable"
	"github.com/cockroachdb/pebble/sstable/blob"
)

// ValueSeparationOutputConfig is used to configure value separation for an
// individual compaction output.
type ValueSeparationOutputConfig struct {
	// MinimumSize imposes a lower bound on the size of values that can be
	// separated into a blob file. Values smaller than this are written to the
	// sstable (possibly to a value block within the sstable). Note that this
	// bound does not apply when suffix-based separation is enabled and the KV
	// is likely MVCC garbage; see DisableValueSeparationBySuffix and
	// MinimumMVCCGarbageSize.
	MinimumSize int
	// DisableValueSeparationBySuffix indicates whether we should consider the
	// KV suffix when separating values (e.g. for MVCC garbage). See
	// pebble.ValueStoragePolicyAdjustment for details.
	DisableValueSeparationBySuffix bool
	// MinimumMVCCGarbageSize imposes a new minimum size required for value
	// separation into a blob file only if the value is likely MVCC garbage.
	// See sstable.IsLikelyMVCCGarbage for the exact criteria we use to
	// determine whether a value is likely MVCC garbage. If 0, all MVCC garbage
	// values are separated.
	MinimumMVCCGarbageSize int
}

// ValueSeparation defines an interface for writing some values to separate blob
// files.
type ValueSeparation interface {
	// SetNextOutputConfig is called when a compaction is starting a new output
	// sstable. It can be used to configure value separation specifically for
	// the next compaction output.
	SetNextOutputConfig(config ValueSeparationOutputConfig)
	OutputConfig() ValueSeparationOutputConfig
	// EstimatedFileSize returns an estimate of the disk space consumed by the
	// current, pending blob file if it were closed now. If no blob file has
	// been created, it returns 0.
	EstimatedFileSize() uint64
	// EstimatedReferenceSize returns an estimate of the disk space consumed by
	// the current output sstable's blob references so far.
	EstimatedReferenceSize() uint64
	// Add adds the provided key-value pair to the provided sstable writer,
	// possibly separating the value into a blob file. The provided meta is
	// the iterator-derived KV metadata associated with the current key/value.
	Add(tw sstable.RawWriter, kv *base.InternalKV, forceObsolete bool, isLikelyMVCCGarbage bool, meta base.KVMeta) error
	// FinishOutput is called when a compaction is finishing an output sstable.
	// It returns the table's blob references, which will be added to the
	// table's TableMetadata, and stats and metadata describing a newly
	// constructed blob file if any. If an error is returned, NewBlobFiles still
	// lists any blob files that were created, so that they can be removed.
	FinishOutput() (ValueSeparationMetadata, error)
}

// NewBlobFileInfo describes a newly written blob file
// created by value separation. This is returned by
// ValueSeparation.FinishOutput.
type NewBlobFileInfo struct {
	FileStats    blob.FileWriterStats
	FileObject   objstorage.ObjectMetadata
	FileMetadata *manifest.PhysicalBlobFile
}

// ValueSeparationMetadata describes metadata about a table's blob references,
// and optionally a newly constructed blob file.
type ValueSeparationMetadata struct {
	BlobReferences     manifest.BlobReferences
	BlobReferenceSize  uint64
	BlobReferenceDepth manifest.BlobReferenceDepth

	// The below fields are only populated if a new blob file was created.
	NewBlobFiles []NewBlobFileInfo
}

// NeverSeparateValues is a ValueSeparation implementation that never separates
// values into external blob files. It is the default value if no
// ValueSeparation implementation is explicitly provided.
type NeverSeparateValues struct{}

// Assert that NeverSeparateValues implements the ValueSeparation interface.
var _ ValueSeparation = NeverSeparateValues{}

// SetNextOutputConfig implements the ValueSeparation interface.
func (NeverSeparateValues) SetNextOutputConfig(config ValueSeparationOutputConfig) {}

func (NeverSeparateValues) OutputConfig() ValueSeparationOutputConfig {
	return ValueSeparationOutputConfig{}
}

// EstimatedFileSize implements the ValueSeparation interface.
func (NeverSeparateValues) EstimatedFileSize() uint64 { return 0 }

// EstimatedReferenceSize implements the ValueSeparation interface.
func (NeverSeparateValues) EstimatedReferenceSize() uint64 { return 0 }

// Add implements the ValueSeparation interface.
func (NeverSeparateValues) Add(
	tw sstable.RawWriter, kv *base.InternalKV, forceObsolete bool, _ bool, meta base.KVMeta,
) error {
	v, _, err := kv.Value(nil)
	if err != nil {
		return err
	}
	return tw.Add(kv.K, v, forceObsolete, meta)
}

// FinishOutput implements the ValueSeparation interface.
func (NeverSeparateValues) FinishOutput() (ValueSeparationMetadata, error) {
	return ValueSeparationMetadata{}, nil
}
