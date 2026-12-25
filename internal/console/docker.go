package console

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const projectLabel = "com.docker.compose.project"
const managedLabel = "io.oracache.console.managed"
const nodeLabel = "io.oracache.console.node"
const groupLabel = "io.oracache.console.group"
const peerLabel = "io.oracache.console.peer"
const operationLabel = "io.oracache.console.operation"

var dockerID = regexp.MustCompile(`^[a-f0-9]{64}$`)

type DockerConfig struct {
	Socket, Project, Network, Image, Token string
	Writes                                 bool
}

type dockerProvider struct {
	cfg   DockerConfig
	http  *http.Client
	slots chan struct{}
}

type dockerContainer struct {
	ID      string `json:"Id"`
	Names   []string
	Image   string
	State   string
	Status  string
	Created int64
	Labels  map[string]string
	Ports   []struct {
		IP                      string
		PrivatePort, PublicPort int
		Type                    string
	}
	NetworkSettings struct{ Networks map[string]struct{} }
}

type containerSummary struct {
	ID       string   `json:"id"`
	Name     string   `json:"name"`
	Service  string   `json:"service"`
	Image    string   `json:"image"`
	State    string   `json:"state"`
	Status   string   `json:"status"`
	Created  int64    `json:"created"`
	Ports    []string `json:"ports"`
	Networks []string `json:"networks"`
	Managed  bool     `json:"managed"`
	Node     string   `json:"node,omitempty"`
}

type dockerInspect struct {
	ID      string `json:"Id"`
	Image   string
	Created string
	State   struct {
		Status, StartedAt, FinishedAt string
		Running, OOMKilled            bool
		ExitCode                      int
	}
	Config struct {
		Tty             bool
		Image           string
		Labels          map[string]string
		Entrypoint, Cmd []string
	}
	HostConfig struct {
		Memory, NanoCpus int64
		RestartPolicy    struct{ Name string }
	}
	NetworkSettings struct {
		Networks map[string]struct {
			IPAddress string
			Aliases   []string
			NetworkID string `json:"NetworkID"`
		}
		Ports map[string][]struct{ HostIP, HostPort string }
	}
	Mounts []struct {
		Type, Name, Destination string
		RW                      bool
	}
}

type nodeTemplate struct {
	Node      string `json:"node"`
	Group     string `json:"group"`
	Region    string `json:"region"`
	Peer      string `json:"peer"`
	Operation string `json:"operation"`
	MemoryMiB int64  `json:"memory_mib"`
	CPUMilli  int64  `json:"cpu_milli"`
}

func Provisioner(cfg DockerConfig) (http.Handler, error) {
	if !identifier.MatchString(cfg.Project) || cfg.Network != cfg.Project+"_default" ||
		cfg.Image == "" || len(cfg.Token) < 32 {
		return nil, errors.New("invalid Docker provisioner project, network, image or token")
	}
	d := &dockerProvider{cfg: cfg, slots: make(chan struct{}, 6), http: &http.Client{
		Timeout: 8 * time.Second, Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var dialer net.Dialer
			return dialer.DialContext(ctx, "unix", cfg.Socket)
		}},
	}}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.HandleFunc("GET /containers", d.list)
	mux.HandleFunc("GET /events", d.events)
	mux.HandleFunc("GET /containers/{id}/{resource}", d.detail)
	mux.HandleFunc("GET /{resource}", d.inventory)
	mux.HandleFunc("POST /nodes", d.provision)
	mux.HandleFunc("POST /nodes/ready", d.ready)
	mux.HandleFunc("POST /nodes/cleanup", d.cleanup)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/healthz" && subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+cfg.Token)) != 1 {
			fail(w, http.StatusForbidden, "Provisioner authorization required")
			return
		}
		select {
		case d.slots <- struct{}{}:
			defer func() { <-d.slots }()
		default:
			fail(w, http.StatusTooManyRequests, "Provisioner busy")
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, 8192)
		mux.ServeHTTP(w, r)
	}), nil
}

type engineError int

func (e engineError) Error() string { return fmt.Sprintf("Docker Engine HTTP %d", e) }

func (d *dockerProvider) engine(ctx context.Context, method, endpoint string, payload any) ([]byte, error) {
	var body io.Reader
	if payload != nil {
		encoded, err := json.Marshal(payload)
		if err != nil {
			return nil, fmt.Errorf("encode Docker request: %w", err)
		}
		body = bytes.NewReader(encoded)
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://docker/v1.44"+endpoint, body)
	if err != nil {
		return nil, fmt.Errorf("configure Docker request: %w", err)
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := d.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("Docker Engine unavailable: %w", err)
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return nil, engineError(res.StatusCode)
	}
	limit := int64(4 << 20)
	if strings.Contains(endpoint, "/logs?") {
		limit = 512 << 10
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, limit))
	if err != nil {
		return nil, fmt.Errorf("read Docker response: %w", err)
	}
	return data, nil
}

func (d *dockerProvider) read(ctx context.Context, endpoint string, dest any) error {
	data, err := d.engine(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(data, dest); err != nil {
		return fmt.Errorf("decode Docker response: %w", err)
	}
	return nil
}

func (d *dockerProvider) projectFilter() string {
	filters, _ := json.Marshal(map[string][]string{"label": {projectLabel + "=" + d.cfg.Project}})
	return url.QueryEscape(string(filters))
}

func (d *dockerProvider) containers(ctx context.Context) ([]dockerContainer, error) {
	var containers []dockerContainer
	err := d.read(ctx, "/containers/json?all=1&filters="+d.projectFilter(), &containers)
	return containers, err
}

func (d *dockerProvider) list(w http.ResponseWriter, r *http.Request) {
	containers, err := d.containers(r.Context())
	if err != nil {
		fail(w, http.StatusServiceUnavailable, "Docker inventory unavailable")
		return
	}
	out := make([]containerSummary, 0, len(containers))
	for _, c := range containers {
		if c.Labels[projectLabel] != d.cfg.Project || len(c.Names) == 0 {
			continue
		}
		item := containerSummary{ID: c.ID, Name: strings.TrimPrefix(c.Names[0], "/"), Image: c.Image, State: c.State,
			Status: c.Status, Service: c.Labels["com.docker.compose.service"], Created: c.Created,
			Managed: c.Labels[managedLabel] == "true", Node: c.Labels[nodeLabel]}
		if item.Managed {
			item.Service = "storage-node"
		}
		for _, p := range c.Ports {
			internal := fmt.Sprintf("%d/%s", p.PrivatePort, p.Type)
			if p.PublicPort != 0 {
				internal = net.JoinHostPort(p.IP, strconv.Itoa(p.PublicPort)) + " → " + internal
			}
			item.Ports = append(item.Ports, internal)
		}
		for network := range c.NetworkSettings.Networks {
			item.Networks = append(item.Networks, network)
		}
		out = append(out, item)
	}
	sortContainers(out)
	respond(w, http.StatusOK, out)
}

func (d *dockerProvider) inspect(ctx context.Context, ref string) (dockerInspect, error) {
	var c dockerInspect
	if err := d.read(ctx, "/containers/"+url.PathEscape(ref)+"/json", &c); err != nil {
		return c, err
	}
	if c.Config.Labels[projectLabel] != d.cfg.Project {
		return c, engineError(http.StatusNotFound)
	}
	return c, nil
}

func (d *dockerProvider) detail(w http.ResponseWriter, r *http.Request) {
	id, item := r.PathValue("id"), r.PathValue("resource")
	if !dockerID.MatchString(id) {
		fail(w, 400, "Invalid container ID")
		return
	}
	c, err := d.inspect(r.Context(), id)
	if err != nil {
		dockerFailure(w, err)
		return
	}
	switch item {
	case "inspect":
		respond(w, 200, map[string]any{"id": c.ID, "image": c.Config.Image, "created": c.Created, "state": c.State,
			"ports": c.NetworkSettings.Ports, "networks": c.NetworkSettings.Networks,
			"memory_limit": c.HostConfig.Memory, "cpu_nanos": c.HostConfig.NanoCpus,
			"restart": c.HostConfig.RestartPolicy.Name, "mounts": c.Mounts})
	case "stats":
		var stats struct {
			MemoryStats struct{ Usage, Limit uint64 }
			PidsStats   struct{ Current uint64 }
			CPUStats    struct {
				CPUUsage struct {
					Total uint64 `json:"total_usage"`
				} `json:"cpu_usage"`
				System uint64 `json:"system_cpu_usage"`
				Online uint64 `json:"online_cpus"`
			} `json:"cpu_stats"`
			Previous struct {
				CPUUsage struct {
					Total uint64 `json:"total_usage"`
				} `json:"cpu_usage"`
				System uint64 `json:"system_cpu_usage"`
			} `json:"precpu_stats"`
		}
		if !c.State.Running {
			fail(w, 409, "Container is stopped")
			return
		}
		// Docker's field names contain underscores.
		var raw map[string]json.RawMessage
		if err := d.read(r.Context(), "/containers/"+id+"/stats?stream=false", &raw); err != nil {
			dockerFailure(w, err)
			return
		}
		for key, dest := range map[string]any{"memory_stats": &stats.MemoryStats, "pids_stats": &stats.PidsStats,
			"cpu_stats": &stats.CPUStats, "precpu_stats": &stats.Previous} {
			if value, ok := raw[key]; ok {
				if err := json.Unmarshal(value, dest); err != nil {
					fail(w, 502, "Invalid Docker stats")
					return
				}
			}
		}
		var cpu *float64
		if stats.CPUStats.System > stats.Previous.System && stats.CPUStats.CPUUsage.Total >= stats.Previous.CPUUsage.Total && stats.CPUStats.Online > 0 {
			value := float64(stats.CPUStats.CPUUsage.Total-stats.Previous.CPUUsage.Total) * 100 *
				float64(stats.CPUStats.Online) / float64(stats.CPUStats.System-stats.Previous.System)
			cpu = &value
		}
		respond(w, 200, map[string]any{"memory_bytes": stats.MemoryStats.Usage, "memory_limit": stats.MemoryStats.Limit,
			"processes": stats.PidsStats.Current, "cpu_percent": cpu})
	case "logs":
		tail, _ := strconv.Atoi(r.URL.Query().Get("tail"))
		if tail < 1 || tail > 500 {
			tail = 150
		}
		stream := r.URL.Query().Get("stream")
		endpoint := fmt.Sprintf("/containers/%s/logs?stdout=%t&stderr=%t&timestamps=true&tail=%d",
			id, stream != "stderr", stream != "stdout", tail)
		data, err := d.engine(r.Context(), http.MethodGet, endpoint, nil)
		if err != nil {
			dockerFailure(w, err)
			return
		}
		respond(w, 200, dockerLogs(data, c.Config.Tty))
	default:
		fail(w, 404, "Unknown container resource")
	}
}

type logEntry struct {
	Stream string `json:"stream"`
	Text   string `json:"text"`
}

func dockerLogs(data []byte, tty bool) []logEntry {
	logs := []logEntry{}
	if tty {
		return append(logs, logEntry{"combined", string(data)})
	}
	for len(data) >= 8 {
		size := int(binary.BigEndian.Uint32(data[4:8]))
		stream := "stdout"
		if data[0] == 2 || data[0] == 3 {
			stream = "stderr"
		}
		data = data[8:]
		if size > len(data) {
			break
		}
		logs = append(logs, logEntry{stream, string(data[:size])})
		data = data[size:]
	}
	return logs
}

func (d *dockerProvider) inventory(w http.ResponseWriter, r *http.Request) {
	switch r.PathValue("resource") {
	case "networks":
		var items []struct {
			ID                  string `json:"Id"`
			Name, Driver, Scope string
			Internal            bool
			IPAM                struct {
				Config []struct{ Subnet, Gateway string }
			}
		}
		if err := d.read(r.Context(), "/networks?filters="+d.projectFilter(), &items); err != nil {
			dockerFailure(w, err)
			return
		}
		respond(w, 200, items)
	case "volumes":
		var items struct {
			Volumes []struct{ Name, Driver, Scope, CreatedAt string }
		}
		if err := d.read(r.Context(), "/volumes?filters="+d.projectFilter(), &items); err != nil {
			dockerFailure(w, err)
			return
		}
		respond(w, 200, items.Volumes)
	default:
		fail(w, 404, "Unknown infrastructure resource")
	}
}

func (d *dockerProvider) events(w http.ResponseWriter, r *http.Request) {
	now := time.Now().UTC()
	since, err := time.Parse(time.RFC3339Nano, r.URL.Query().Get("since"))
	if err != nil || since.After(now) || now.Sub(since) > time.Minute {
		fail(w, 400, "Invalid Docker event interval")
		return
	}
	filters, _ := json.Marshal(map[string][]string{
		"label": {projectLabel + "=" + d.cfg.Project}, "type": {"container"},
		"event": {"create", "start", "stop", "die", "destroy"},
	})
	query := url.Values{"filters": {string(filters)}, "since": {since.Format(time.RFC3339Nano)}, "until": {now.Format(time.RFC3339Nano)}}
	data, err := d.engine(r.Context(), http.MethodGet, "/events?"+query.Encode(), nil)
	if err != nil {
		dockerFailure(w, err)
		return
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	out := []event{}
	titles := map[string]string{"create": "Container created", "start": "Container started", "stop": "Container stopped",
		"die": "Container exited", "destroy": "Container removed"}
	for len(out) < 80 {
		var item struct {
			Action   string
			TimeNano int64
			Actor    struct{ Attributes map[string]string }
		}
		err := decoder.Decode(&item)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			fail(w, 502, "Invalid Docker event response")
			return
		}
		if title, ok := titles[item.Action]; ok && item.Actor.Attributes[projectLabel] == d.cfg.Project {
			out = append(out, event{time.Unix(0, item.TimeNano).UTC(), "Docker Engine", title, item.Actor.Attributes["name"]})
		}
	}
	respond(w, 200, out)
}

func dockerFailure(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, engineError(404)):
		fail(w, 404, "Project resource not found")
	case errors.Is(err, engineError(409)):
		fail(w, 409, "Docker resource conflict")
	default:
		fail(w, 502, "Docker Engine operation failed")
	}
}
