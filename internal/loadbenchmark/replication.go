package loadbenchmark

import (
	"bytes"
	"context"
	"fmt"
	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"sort"
	"sync"
	"time"
)

type AckStats struct {
	Attempted int     `json:"attempted"`
	Success   int     `json:"success"`
	Errors    int     `json:"errors"`
	P50MS     float64 `json:"p50_ms"`
	P95MS     float64 `json:"p95_ms"`
	P99MS     float64 `json:"p99_ms"`
}
type ReplicationStats struct {
	Region     string  `json:"region"`
	Attempted  int     `json:"attempted"`
	Delivered  int     `json:"delivered"`
	Mismatches int     `json:"mismatches"`
	Timeouts   int     `json:"timeouts"`
	P50MS      float64 `json:"p50_ms"`
	P95MS      float64 `json:"p95_ms"`
	P99MS      float64 `json:"p99_ms"`
}

func percentiles(v []float64) (float64, float64, float64) {
	sort.Float64s(v)
	return percentile(v, 50), percentile(v, 95), percentile(v, 99)
}
func (s *Service) replicate(ctx context.Context, settings Settings, namespace string) error {
	t := s.current().Topology
	if t == nil || !t.Ready || len(t.Regions) < 2 {
		return fmt.Errorf("replication requires at least two ready regions")
	}
	clients := map[string]pb.CacheGatewayClient{}
	master := ""
	slaves := []string{}
	for _, r := range t.Regions {
		g := s.gateways[r.ID][0]
		conn, e := grpc.NewClient(g.Address, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if e != nil {
			return e
		}
		defer conn.Close()
		clients[r.ID] = pb.NewCacheGatewayClient(conn)
		if r.Role == "master" {
			master = r.ID
		} else {
			slaves = append(slaves, r.ID)
		}
	}
	if master == "" {
		return fmt.Errorf("no master region")
	}
	ack := AckStats{}
	ackValues := []float64{}
	results := make([]ReplicationStats, len(slaves))
	lags := make([][]float64, len(slaves))
	for i, r := range slaves {
		results[i].Region = r
	}
	for n := 0; n < settings.Requests; n++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		key := fmt.Sprintf("%s-repl-%d", namespace, n)
		payload := []byte(key)
		ack.Attempted++
		start := time.Now()
		call, cancel := context.WithTimeout(ctx, 5*time.Second)
		put, e := clients[master].Put(call, &pb.PutRequest{Key: key, Data: payload, Hints: &pb.RoutingHints{LocalOnly: true, PreferRegion: master}})
		cancel()
		at := time.Now()
		if e != nil || put.GetStatus() != pb.PutStatus_PUT_STATUS_OK || put.GetServedBy().GetRegion() != master || put.GetServedBy().GetFailover() {
			ack.Errors++
		} else {
			ack.Success++
			ackValues = append(ackValues, float64(at.Sub(start))/float64(time.Millisecond))
			var wg sync.WaitGroup
			for i, region := range slaves {
				wg.Add(1)
				go func() {
					defer wg.Done()
					r := &results[i]
					r.Attempted++
					probe, cancel := context.WithTimeout(ctx, 5*time.Second)
					defer cancel()
					for {
						call, stop := context.WithTimeout(probe, 500*time.Millisecond)
						got, err := clients[region].Get(call, &pb.GetRequest{Key: key, Hints: &pb.RoutingHints{LocalOnly: true, PreferRegion: region}})
						stop()
						if err == nil && got.GetStatus() == pb.GetStatus_GET_STATUS_HIT {
							if got.GetServedBy().GetRegion() != region || got.GetServedBy().GetFailover() || got.GetRev() != put.GetRev() || !bytes.Equal(got.GetData(), payload) {
								r.Mismatches++
							} else {
								r.Delivered++
								lags[i] = append(lags[i], float64(time.Since(at))/float64(time.Millisecond))
							}
							return
						}
						select {
						case <-probe.Done():
							r.Timeouts++
							return
						case <-time.After(20 * time.Millisecond):
						}
					}
				}()
			}
			wg.Wait()
		}
		ack.P50MS, ack.P95MS, ack.P99MS = percentiles(ackValues)
		for i := range results {
			results[i].P50MS, results[i].P95MS, results[i].P99MS = percentiles(lags[i])
		}
		s.mu.Lock()
		a := ack
		s.run.WriteAck = &a
		s.run.ReplicationResults = append([]ReplicationStats{}, results...)
		s.run.Completed = n + 1
		s.mu.Unlock()
	}
	if ack.Errors > 0 {
		return fmt.Errorf("%d writes failed", ack.Errors)
	}
	for _, r := range results {
		if r.Timeouts > 0 || r.Mismatches > 0 {
			return fmt.Errorf("replication verification failed in %s", r.Region)
		}
	}
	return nil
}
