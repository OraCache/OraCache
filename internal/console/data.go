package console

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

type callResult struct {
	Transport  string          `json:"transport"`
	DurationMS int64           `json:"duration_ms"`
	Result     json.RawMessage `json:"result"`
}

func (s *Server) data(w http.ResponseWriter, r *http.Request) {
	regional, ok := s.regions[r.URL.Query().Get("region")]
	if !ok {
		fail(w, http.StatusBadRequest, "Select a configured region")
		return
	}
	method := r.PathValue("method")
	if method != "get" && method != "batch-get" && !s.cfg.WriteEnabled {
		fail(w, http.StatusForbidden, "Cache writes are disabled")
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		fail(w, http.StatusRequestEntityTooLarge, "Request exceeds the size limit")
		return
	}
	started := time.Now()
	ctx, cancel := context.WithTimeout(r.Context(), 7*time.Second)
	defer cancel()
	result, err := invokeCache(ctx, regional.cache, method, body)
	if err != nil {
		rpcFailure(w, err, time.Since(started))
		return
	}
	respond(w, http.StatusOK, callResult{Transport: "OK", DurationMS: time.Since(started).Milliseconds(),
		Result: marshal(result)})
}

func invokeCache(ctx context.Context, client pb.CacheGatewayClient, method string, body []byte) (proto.Message, error) {
	parse := func(message proto.Message) error {
		if err := protojson.Unmarshal(body, message); err != nil {
			return status.Error(codes.InvalidArgument, "Invalid request fields or value")
		}
		return nil
	}
	validKey := func(key string) bool { return key != "" && len(key) <= 4096 }
	badKey := status.Error(codes.InvalidArgument, "A non-empty key of at most 4096 bytes is required")
	switch method {
	case "get":
		var req pb.GetRequest
		if err := parse(&req); err != nil {
			return nil, err
		}
		if !validKey(req.GetKey()) {
			return nil, badKey
		}
		return client.Get(ctx, &req)
	case "put":
		var req pb.PutRequest
		if err := parse(&req); err != nil {
			return nil, err
		}
		if !validKey(req.GetKey()) {
			return nil, badKey
		}
		return client.Put(ctx, &req)
	case "delete":
		var req pb.DeleteRequest
		if err := parse(&req); err != nil {
			return nil, err
		}
		if !validKey(req.GetKey()) {
			return nil, badKey
		}
		return client.Delete(ctx, &req)
	case "batch-get":
		var req pb.BatchGetRequest
		if err := parse(&req); err != nil {
			return nil, err
		}
		if len(req.Items) == 0 || len(req.Items) > 100 {
			return nil, status.Error(codes.InvalidArgument, "Batch size must be 1–100")
		}
		for _, item := range req.Items {
			if !validKey(item.GetKey()) {
				return nil, badKey
			}
		}
		return client.BatchGet(ctx, &req)
	case "batch-put":
		var req pb.BatchPutRequest
		if err := parse(&req); err != nil {
			return nil, err
		}
		if len(req.Items) == 0 || len(req.Items) > 100 {
			return nil, status.Error(codes.InvalidArgument, "Batch size must be 1–100")
		}
		for _, item := range req.Items {
			if !validKey(item.GetKey()) {
				return nil, badKey
			}
		}
		return client.BatchPut(ctx, &req)
	default:
		return nil, status.Error(codes.Unimplemented, "Unknown cache operation")
	}
}

type comparison struct {
	Region   string          `json:"region"`
	Observed time.Time       `json:"observed"`
	Status   string          `json:"status,omitempty"`
	Rev      string          `json:"rev,omitempty"`
	Latest   string          `json:"latest_rev,omitempty"`
	Bytes    *int            `json:"bytes,omitempty"`
	Hash     string          `json:"sha256,omitempty"`
	Served   json.RawMessage `json:"served_by,omitempty"`
	Error    string          `json:"error,omitempty"`
}

func (s *Server) compare(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Key string `json:"key"`
	}
	if !decode(w, r, &req) {
		return
	}
	if req.Key == "" || len(req.Key) > 4096 {
		fail(w, http.StatusBadRequest, "A valid key is required")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	items := make([]comparison, len(s.cfg.Regions))
	var group sync.WaitGroup
	for i, region := range s.cfg.Regions {
		group.Go(func() {
			items[i] = compareRegion(ctx, s.regions[region.ID].cache, region.ID, req.Key)
		})
	}
	group.Wait()
	respond(w, http.StatusOK, items)
}

func compareRegion(ctx context.Context, cache pb.CacheGatewayClient, region, key string) comparison {
	res, err := cache.Get(ctx, &pb.GetRequest{Key: key,
		Hints: &pb.RoutingHints{LocalOnly: true, PreferRegion: region}})
	item := comparison{Region: region, Observed: time.Now().UTC()}
	if err != nil {
		item.Error = status.Code(err).String()
		return item
	}
	if res.GetServedBy().GetRegion() != region || res.GetServedBy().GetFailover() {
		item.Error = "Gateway did not confirm a local response"
		return item
	}
	item.Served = marshal(res.GetServedBy())
	item.Status = res.GetStatus().String()
	item.Rev = fmt.Sprint(res.GetRev())
	item.Latest = fmt.Sprint(res.GetLatestRev())
	if res.GetStatus() == pb.GetStatus_GET_STATUS_HIT {
		sum := sha256.Sum256(res.GetData())
		size := len(res.GetData())
		item.Bytes = &size
		item.Hash = hex.EncodeToString(sum[:])
	}
	return item
}
