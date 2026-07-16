package telesqs

import (
	"bufio"
	"encoding/json"
	"io"
)

// Metric mirrors one line of Telegraf's execd "json" data_format: a single
// measurement with its tags/fields, as Telegraf's JSON output serializer
// writes it (one JSON object per line on stdin).
type Metric struct {
	Name      string                 `json:"name"`
	Tags      map[string]string      `json:"tags"`
	Fields    map[string]interface{} `json:"fields"`
	Timestamp int64                  `json:"timestamp"` // unix seconds
}

// DecodeMetrics reads newline-delimited JSON metrics from r and sends each
// decoded Metric on the returned channel. The channel is closed when r is
// exhausted or on the first decode error.
func DecodeMetrics(r io.Reader) <-chan Metric {
	out := make(chan Metric)
	go func() {
		defer close(out)
		scanner := bufio.NewScanner(r)
		scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
		for scanner.Scan() {
			line := scanner.Bytes()
			if len(line) == 0 {
				continue
			}
			var m Metric
			if err := json.Unmarshal(line, &m); err != nil {
				logf("dropping malformed metric line: %v", err)
				continue
			}
			out <- m
		}
	}()
	return out
}
