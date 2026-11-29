package main

import (
	"encoding/json"
	"fmt"
	"sort"
	"time"
)

func printSummary(options runOptions, elapsed time.Duration, results resultSnapshot, batches batchSnapshot) error {
	codecs := map[string]int{}
	codecNames := map[uint8]string{0: "none", 1: "gzip", 2: "snappy", 3: "lz4", 4: "zstd"}
	for codec, count := range batches.CompressionTypes {
		codecs[codecNames[codec]] = count
	}

	printable := struct {
		Topic             string         `json:"topic"`
		Acks              string         `json:"acks"`
		Idempotent        bool           `json:"idempotent"`
		Retries           int            `json:"retries"`
		Linger            time.Duration  `json:"linger_ns"`
		BatchBytes        int            `json:"batch_bytes"`
		Compression       string         `json:"requested_compression"`
		PayloadPadding    int            `json:"payload_padding_bytes"`
		KeyMode           string         `json:"key_mode"`
		Elapsed           string         `json:"elapsed"`
		Succeeded         int            `json:"succeeded"`
		Failed            int            `json:"failed"`
		RecordsPerSecond  float64        `json:"records_per_second"`
		PartitionCounts   map[int32]int  `json:"partition_counts"`
		BatchCount        int            `json:"batch_count"`
		AverageBatchSize  float64        `json:"average_records_per_batch"`
		UncompressedBytes int            `json:"uncompressed_bytes"`
		CompressedBytes   int            `json:"compressed_bytes"`
		CompressionRatio  float64        `json:"compressed_over_uncompressed_ratio"`
		CompressionCodecs map[string]int `json:"compression_codecs_observed"`
		FirstError        string         `json:"first_error,omitempty"`
	}{
		Topic: options.topic, Acks: options.acks, Idempotent: options.idempotent,
		Retries: options.retries, Linger: options.linger, Compression: options.compression,
		BatchBytes: options.batchBytes, PayloadPadding: options.payloadBytes,
		KeyMode: options.keyMode, Elapsed: elapsed.Round(time.Millisecond).String(),
		Succeeded: results.Succeeded, Failed: results.Failed,
		RecordsPerSecond:  recordsPerSecond(results.Succeeded, elapsed),
		PartitionCounts:   sortedPartitionCounts(results.PartitionCounts),
		BatchCount:        batches.Batches,
		AverageBatchSize:  averageBatchSize(batches),
		UncompressedBytes: batches.UncompressedBytes,
		CompressedBytes:   batches.CompressedBytes,
		CompressionRatio:  compressionRatio(batches),
		CompressionCodecs: codecs,
		FirstError:        results.FirstError,
	}

	encoded, err := json.MarshalIndent(printable, "", "  ")
	if err != nil {
		return fmt.Errorf("format load summary: %w", err)
	}
	fmt.Println(string(encoded))
	return nil
}

func sortedPartitionCounts(counts map[int32]int) map[int32]int {
	partitions := make([]int, 0, len(counts))
	for partition := range counts {
		partitions = append(partitions, int(partition))
	}

	sort.Ints(partitions)

	sorted := make(map[int32]int, len(partitions))
	for _, partition := range partitions {
		sorted[int32(partition)] = counts[int32(partition)]
	}
	return sorted
}

func recordsPerSecond(succeeded int, elapsed time.Duration) float64 {
	return float64(succeeded) / elapsed.Seconds()
}

func averageBatchSize(batches batchSnapshot) float64 {
	if batches.Batches == 0 {
		return 0
	}
	return float64(batches.Records) / float64(batches.Batches)
}

func compressionRatio(batches batchSnapshot) float64 {
	if batches.UncompressedBytes == 0 {
		return 0
	}
	return float64(batches.CompressedBytes) / float64(batches.UncompressedBytes)
}
