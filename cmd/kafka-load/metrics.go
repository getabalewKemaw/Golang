package main

import (
	"sync"

	"github.com/twmb/franz-go/pkg/kgo"
)

type resultSnapshot struct {
	Succeeded       int
	Failed          int
	PartitionCounts map[int32]int
	FirstError      string
}

type resultMetrics struct {
	mu              sync.Mutex
	succeeded       int
	failed          int
	partitionCounts map[int32]int
	firstError      string
}

func newResultMetrics() *resultMetrics {
	return &resultMetrics{partitionCounts: make(map[int32]int)}
}

func (metrics *resultMetrics) recordCompleted(record *kgo.Record, err error) {
	metrics.mu.Lock()
	defer metrics.mu.Unlock()
	if err != nil {
		metrics.failed++
		if metrics.firstError == "" {
			metrics.firstError = err.Error()
		}
		return
	}
	metrics.succeeded++
	metrics.partitionCounts[record.Partition]++
}

func (metrics *resultMetrics) snapshot() resultSnapshot {
	metrics.mu.Lock()
	defer metrics.mu.Unlock()
	counts := make(map[int32]int, len(metrics.partitionCounts))
	for partition, count := range metrics.partitionCounts {
		counts[partition] = count
	}
	return resultSnapshot{
		Succeeded:       metrics.succeeded,
		Failed:          metrics.failed,
		PartitionCounts: counts,
		FirstError:      metrics.firstError,
	}
}

type batchSnapshot struct {
	Batches           int
	Records           int
	UncompressedBytes int
	CompressedBytes   int
	CompressionTypes  map[uint8]int
}

// batchMetrics implements franz-go's producer-batch hook.
type batchMetrics struct {
	mu                sync.Mutex
	batches           int
	records           int
	uncompressedBytes int
	compressedBytes   int
	compressionTypes  map[uint8]int
}

func newBatchMetrics() *batchMetrics {
	return &batchMetrics{compressionTypes: make(map[uint8]int)}
}

func (metrics *batchMetrics) OnProduceBatchWritten(_ kgo.BrokerMetadata, _ string, _ int32, batch kgo.ProduceBatchMetrics) {
	metrics.mu.Lock()
	defer metrics.mu.Unlock()
	metrics.batches++
	metrics.records += batch.NumRecords
	metrics.uncompressedBytes += batch.UncompressedBytes
	metrics.compressedBytes += batch.CompressedBytes
	metrics.compressionTypes[batch.CompressionType]++
}

func (metrics *batchMetrics) snapshot() batchSnapshot {
	metrics.mu.Lock()
	defer metrics.mu.Unlock()
	codecs := make(map[uint8]int, len(metrics.compressionTypes))
	for codec, count := range metrics.compressionTypes {
		codecs[codec] = count
	}
	return batchSnapshot{
		Batches:           metrics.batches,
		Records:           metrics.records,
		UncompressedBytes: metrics.uncompressedBytes,
		CompressedBytes:   metrics.compressedBytes,
		CompressionTypes:  codecs,
	}
}
