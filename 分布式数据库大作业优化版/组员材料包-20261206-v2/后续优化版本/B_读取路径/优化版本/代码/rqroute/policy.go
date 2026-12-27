package rqroute

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
)

// isReplicaSafeRead reports whether a query may be served by a read replica.
// This intentionally matches the standalone router's conservative policy.
func isReplicaSafeRead(path string, query map[string][]string) bool {
	if path != "/db/query" {
		return false
	}
	level := ""
	if v, ok := query["level"]; ok && len(v) > 0 {
		level = strings.ToLower(v[0])
	}
	switch level {
	case "none", "auto":
		return true
	default:
		// weak / linearizable / strong / unset must be served by the leader.
		return false
	}
}

func isReplicaSafeRequest(req *http.Request) bool {
	if req == nil || req.URL == nil {
		return false
	}
	switch req.Method {
	case http.MethodGet, http.MethodHead, http.MethodPost:
	default:
		return false
	}
	if req.URL.Path != "/db/query" {
		return false
	}
	return isReplicaSafeQuery(req.URL.RawQuery)
}

// isReplicaSafeQuery reads only the first level parameter. It has the same
// decision as isReplicaSafeRead but avoids allocating a map and decoding every
// query parameter on each request.
func isReplicaSafeQuery(raw string) bool {
	for raw != "" {
		part := raw
		if i := strings.IndexByte(raw, '&'); i >= 0 {
			part, raw = raw[:i], raw[i+1:]
		} else {
			raw = ""
		}
		key, value, hasValue := strings.Cut(part, "=")
		if strings.ContainsRune(key, '%') {
			decoded, err := url.QueryUnescape(key)
			if err != nil {
				continue
			}
			key = decoded
		}
		if key != "level" {
			continue
		}
		if hasValue {
			decoded, err := url.QueryUnescape(value)
			if err != nil {
				continue
			}
			value = decoded
		}
		// This is the first level value, so later parameters cannot override it.
		level := strings.ToLower(value)
		return level == "none" || level == "auto"
	}
	return false
}

// retryableReplicaResponse classifies failures that the leader can plausibly
// serve. A SQL error in results[].error is deliberately not retried because
// it is a query problem rather than evidence that a replica is unavailable.
func retryableReplicaResponse(status int, header http.Header, body []byte) (retry bool, byStatus bool, reason string) {
	switch status {
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true, true, fmt.Sprintf("HTTP %d", status)
	}
	if status < 200 || status >= 300 {
		return false, false, ""
	}
	if len(body) == 0 || len(body) > 1<<20 {
		return false, false, ""
	}
	if ct := header.Get("Content-Type"); ct != "" && !strings.Contains(strings.ToLower(ct), "json") {
		return false, false, ""
	}
	// The ordinary successful response has neither key. Only parse a small
	// error envelope when a top-level error field is present.
	if !bytes.Contains(body, []byte(`"error"`)) && !bytes.Contains(body, []byte(`"error_v2"`)) {
		return false, false, ""
	}
	var envelope struct {
		Error   string          `json:"error"`
		ErrorV2 json.RawMessage `json:"error_v2"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		return false, false, ""
	}
	reason = strings.TrimSpace(envelope.Error)
	if len(envelope.ErrorV2) > 0 && string(envelope.ErrorV2) != "null" {
		var text string
		if err := json.Unmarshal(envelope.ErrorV2, &text); err == nil {
			reason = strings.TrimSpace(strings.Join([]string{reason, text}, " "))
		} else {
			reason = strings.TrimSpace(strings.Join([]string{reason, string(envelope.ErrorV2)}, " "))
		}
	}
	if reason == "" {
		return false, false, ""
	}
	lower := strings.ToLower(reason)
	for _, marker := range []string{
		"stale read",
		"not leader",
		"leader not found",
		"leadership lost",
		"leader is now unknown",
		"no leader",
		"connection refused",
		"connection reset",
		"broken pipe",
		"unexpected eof",
		"i/o timeout",
		"deadline exceeded",
		"service unavailable",
		"not ready",
	} {
		if strings.Contains(lower, marker) {
			return true, false, reason
		}
	}
	return false, false, reason
}

// isTimeoutError recognizes context deadlines and network deadline errors.
func isTimeoutError(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}
