// Package warmup imports an NDJSON dump of new cache entries.
package warmup

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"unicode/utf8"
)

const maxKeyBytes = 4096

// Stats counts processed entries and raw payload bytes, excluding file encoding.
type Stats struct {
	Rows         int64 `json:"rows"`
	PayloadBytes int64 `json:"payload_bytes"`
	Existing     int64 `json:"existing"`
	Retries      int64 `json:"retries"`
}

type record struct {
	Key  string `json:"key"`
	Data []byte `json:"data"`
}

func scan(in io.Reader, maxValueBytes int, consume func(int64, record) error) error {
	return scanRaw(in, maxValueBytes, func(line int64, row record, _ []byte) error {
		return consume(line, row)
	})
}

// scanRaw supplies the original, validated JSON line. The buffer belongs to the
// scanner and is valid only during the callback.
func scanRaw(in io.Reader, maxValueBytes int, consume func(int64, record, []byte) error) error {
	scanner := bufio.NewScanner(in)
	// JSON may encode each key byte as an escape and data as base64.
	scanner.Buffer(make([]byte, 4096), 6*maxKeyBytes+2*maxValueBytes+1024)
	var line int64
	for scanner.Scan() {
		line++
		raw := bytes.TrimSpace(scanner.Bytes())
		if len(raw) == 0 {
			continue
		}
		var row record
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.DisallowUnknownFields()
		if !utf8.Valid(raw) || decoder.Decode(&row) != nil || decoder.InputOffset() != int64(len(raw)) || row.Data == nil ||
			len(row.Key) == 0 || len(row.Key) > maxKeyBytes || len(row.Data) > maxValueBytes {
			return fmt.Errorf("line %d: want a valid key and base64 data within size limits", line)
		}
		if err := consume(line, row, raw); err != nil {
			return err
		}
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("read dump after line %d: %w", line, err)
	}
	return nil
}
