package console

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

const maxBody = 2 << 20

var protoJSON = protojson.MarshalOptions{UseProtoNames: true}

func localHTTP(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host := r.Host
		if name, _, err := net.SplitHostPort(host); err == nil {
			host = name
		}
		host = strings.Trim(host, "[]")
		ip := net.ParseIP(host)
		if host != "localhost" && (ip == nil || !ip.IsLoopback()) {
			fail(w, http.StatusForbidden, "Loopback Host required")
			return
		}
		origin := r.Header.Get("Origin")
		if origin != "" && origin != "http://"+r.Host && origin != "https://"+r.Host {
			fail(w, http.StatusForbidden, "Cross-origin request rejected")
			return
		}
		if r.Method != http.MethodGet && r.Method != http.MethodHead && origin == "" {
			fail(w, http.StatusForbidden, "Same-origin request required")
			return
		}
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("X-Frame-Options", "DENY")
		if !strings.HasPrefix(r.URL.Path, "/grpcui/") {
			w.Header().Set("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' blob: data:; object-src 'none'; frame-ancestors 'none'; base-uri 'self'")
		}
		if strings.HasPrefix(r.URL.Path, "/api/") {
			w.Header().Set("Cache-Control", "no-store")
		}
		r.Body = http.MaxBytesReader(w, r.Body, maxBody)
		next.ServeHTTP(w, r)
	})
}

func respond(w http.ResponseWriter, statusCode int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	_ = json.NewEncoder(w).Encode(value)
}

func fail(w http.ResponseWriter, statusCode int, message string) {
	respond(w, statusCode, map[string]string{"error": message})
}

func decode(w http.ResponseWriter, r *http.Request, dest any) bool {
	if !strings.HasPrefix(r.Header.Get("Content-Type"), "application/json") {
		fail(w, http.StatusUnsupportedMediaType, "Expected application/json")
		return false
	}
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dest); err != nil || !errors.Is(decoder.Decode(new(json.RawMessage)), io.EOF) {
		fail(w, http.StatusBadRequest, "Invalid JSON request")
		return false
	}
	return true
}

func marshal(message proto.Message) json.RawMessage {
	data, err := protoJSON.Marshal(message)
	if err != nil {
		return nil
	}
	return data
}

func validEndpoint(value string) bool {
	u, err := url.Parse(value)
	return err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Hostname() != "" &&
		u.User == nil && u.RawQuery == "" && u.Fragment == ""
}

func getJSON(r *http.Request, client *http.Client, dest any) error {
	res, err := client.Do(r)
	if err != nil {
		return fmt.Errorf("upstream request: %w", err)
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode > 299 {
		return fmt.Errorf("upstream HTTP %d", res.StatusCode)
	}
	if err := json.NewDecoder(io.LimitReader(res.Body, 6<<20)).Decode(dest); err != nil {
		return fmt.Errorf("decode upstream: %w", err)
	}
	return nil
}

func rpcFailure(w http.ResponseWriter, err error, elapsed time.Duration) {
	grpcCode := status.Code(err)
	httpCode := http.StatusBadGateway
	switch grpcCode {
	case codes.InvalidArgument:
		httpCode = http.StatusBadRequest
	case codes.FailedPrecondition, codes.Aborted, codes.AlreadyExists:
		httpCode = http.StatusConflict
	case codes.Unavailable:
		httpCode = http.StatusServiceUnavailable
	case codes.DeadlineExceeded:
		httpCode = http.StatusGatewayTimeout
	case codes.Unimplemented:
		httpCode = http.StatusNotImplemented
	}
	respond(w, httpCode, map[string]any{"error": "Gateway RPC " + grpcCode.String(),
		"transport": grpcCode.String(), "duration_ms": elapsed.Milliseconds()})
}

func unmarshalProto(data []byte, target proto.Message) error {
	return protojson.Unmarshal(data, target)
}
