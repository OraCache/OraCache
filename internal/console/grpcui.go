package console

import (
	"fmt"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
)

func (s *Server) registerGRPCUI(mux *http.ServeMux) error {
	for _, region := range s.cfg.Regions {
		if region.GRPCUI == "" {
			continue
		}
		if !validEndpoint(region.GRPCUI) {
			return fmt.Errorf("invalid grpcui endpoint for %s", region.ID)
		}
		target, err := url.Parse(region.GRPCUI)
		if err != nil {
			return fmt.Errorf("parse grpcui endpoint: %w", err)
		}
		proxy := &httputil.ReverseProxy{
			Rewrite: func(r *httputil.ProxyRequest) {
				r.SetURL(target)
				r.Out.Header.Del("Authorization")
			},
			ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) {
				fail(w, http.StatusServiceUnavailable, "Regional grpcui unavailable")
			},
		}
		prefix := "/grpcui/" + region.ID + "/"
		invoke := s.limit(proxy.ServeHTTP)
		handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasPrefix(r.URL.Path, prefix+"invoke/") {
				// Enforce the browser-facing allowlist independently of grpcui flags.
				method := strings.TrimPrefix(r.URL.Path, prefix+"invoke/")
				switch method {
				case "gateway.v1.CacheGateway.Get", "gateway.v1.CacheGateway.BatchGet",
					"membership.v1.MembershipAdmin.GetMembership":
				case "gateway.v1.CacheGateway.Put", "gateway.v1.CacheGateway.Delete", "gateway.v1.CacheGateway.BatchPut":
					if !s.cfg.WriteEnabled {
						fail(w, http.StatusForbidden, "Cache writes are disabled")
						return
					}
				default:
					fail(w, http.StatusForbidden, "RPC is not enabled in grpcui")
					return
				}
				invoke(w, r)
				return
			}
			proxy.ServeHTTP(w, r)
		})
		mux.Handle("GET "+prefix, handler)
		mux.Handle("POST "+prefix, handler)
	}
	return nil
}
