package console

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
)

const sourceGroup = "region-a/shard-0/replication-1"

type seedPeer struct {
	Node string `json:"node"`
	Peer string `json:"peer"`
}

type provisionRequest struct {
	nodeTemplate
	Seeds  []seedPeer `json:"seeds"`
	Leader seedPeer   `json:"leader"`
}

type storageStatus struct {
	NodeID, RegionID, GroupID, Role string
	PeerID                          uint64
	Running, Member, IsLearner      bool
	Store                           struct {
		MaxBytes                   int64
		MaxVersions, MaxValueBytes int
	}
	Replication storageReplication
}

// Storage Node /status returns the normalized replication configuration, with
// all destinations (not the legacy single TargetRegion).
type storageReplication struct {
	SourceRegion, SourceGroupID string
	TargetRegions               []string
	OutboxLimit, ReadLagLimit   int
	OutboxBytesLimit            int64
}

func (r storageReplication) equal(other storageReplication) bool {
	return r.SourceRegion == other.SourceRegion && r.SourceGroupID == other.SourceGroupID &&
		slices.Equal(r.TargetRegions, other.TargetRegions) && r.OutboxLimit == other.OutboxLimit &&
		r.ReadLagLimit == other.ReadLagLimit && r.OutboxBytesLimit == other.OutboxBytesLimit
}

func (r storageReplication) supported(region string) bool {
	if r.OutboxLimit <= 0 || r.ReadLagLimit <= 0 || r.ReadLagLimit > r.OutboxLimit || r.OutboxBytesLimit <= 0 {
		return false
	}
	switch region {
	case "region-a":
		// These are the known fixed demo profiles. Never accept a missing,
		// duplicate or arbitrary target, nor silently omit region-c.
		return r.SourceRegion == "" && r.SourceGroupID == "" &&
			(slices.Equal(r.TargetRegions, []string{"region-b"}) || slices.Equal(r.TargetRegions, []string{"region-b", "region-c"}))
	case "region-b":
		return len(r.TargetRegions) == 0 && r.SourceRegion == "region-a" && r.SourceGroupID == sourceGroup
	default:
		return false
	}
}

func (t nodeTemplate) validIdentity() bool {
	peer, err := strconv.ParseUint(t.Peer, 10, 64)
	return err == nil && peer > 0 && strconv.FormatUint(peer, 10) == t.Peer && identifier.MatchString(t.Node) && validOperationID(t.Operation) &&
		(t.Region == "region-a" || t.Region == "region-b") && t.Group == t.Region+"/shard-0/replication-1"
}

func (t nodeTemplate) resourceLimitsValid() bool {
	return t.MemoryMiB >= 128 && t.MemoryMiB <= 4096 && t.CPUMilli >= 100 && t.CPUMilli <= 4000
}

func (d *dockerProvider) nodeName(t nodeTemplate) string { return d.cfg.Project + "-" + t.Node }
func (t nodeTemplate) clientAddr() string                { return t.Node + ":28091" }
func (t nodeTemplate) raftAddr() string                  { return "http://" + t.Node + ":28191/raft" }

func (d *dockerProvider) matches(c dockerInspect, t nodeTemplate) bool {
	labels := c.Config.Labels
	return labels[managedLabel] == "true" && labels[nodeLabel] == t.Node &&
		labels[peerLabel] == t.Peer && labels[groupLabel] == t.Group
}

func (d *dockerProvider) provision(w http.ResponseWriter, r *http.Request) {
	if !d.cfg.Writes {
		fail(w, 403, "Docker mutations are disabled")
		return
	}
	var provision provisionRequest
	if !decode(w, r, &provision) {
		return
	}
	t := provision.nodeTemplate
	if !t.validIdentity() || !t.resourceLimitsValid() {
		fail(w, 400, "Invalid node or resource limits")
		return
	}
	if len(provision.Seeds) == 0 || len(provision.Seeds) > 32 {
		fail(w, 400, "A bounded set of Raft seeds is required")
		return
	}
	ids, names := map[string]bool{t.Peer: true}, map[string]bool{t.Node: true}
	for _, seed := range provision.Seeds {
		id, err := strconv.ParseUint(seed.Peer, 10, 64)
		if err != nil || id == 0 || strconv.FormatUint(id, 10) != seed.Peer ||
			!identifier.MatchString(seed.Node) || ids[seed.Peer] || names[seed.Node] {
			fail(w, 400, "Invalid Raft seed identity")
			return
		}
		ids[seed.Peer], names[seed.Node] = true, true
	}
	if !slices.Contains(provision.Seeds, provision.Leader) {
		fail(w, 400, "Raft leader must be one of the seed peers")
		return
	}
	ctx := r.Context()
	name := d.nodeName(t)
	c, err := d.inspect(ctx, name)
	if errors.Is(err, engineError(404)) {
		containers, listErr := d.containers(ctx)
		if listErr != nil {
			dockerFailure(w, listErr)
			return
		}
		var count int
		for _, item := range containers {
			if item.Labels[managedLabel] == "true" {
				count++
			}
			if item.Labels["com.docker.compose.service"] == t.Node || item.Labels[nodeLabel] == t.Node {
				fail(w, 409, "Node ID conflicts with an existing container")
				return
			}
		}
		if count >= 12 {
			fail(w, 409, "Dynamic container limit reached")
			return
		}
		settings, settingsErr := d.leaderSettings(ctx, provision)
		if settingsErr != nil {
			fail(w, 409, settingsErr.Error())
			return
		}
		if settings.Store.MaxBytes > (t.MemoryMiB<<20)/3 {
			fail(w, 409, "Container memory must be at least three times the live group Store budget")
			return
		}
		var network struct {
			Labels map[string]string
			ID     string `json:"Id"`
		}
		if err := d.read(ctx, "/networks/"+url.PathEscape(d.cfg.Network), &network); err != nil || network.Labels[projectLabel] != d.cfg.Project {
			fail(w, 409, "Project network unavailable")
			return
		}
		var image struct {
			ID string `json:"Id"`
		}
		if err := d.read(ctx, "/images/"+url.PathEscape(d.cfg.Image)+"/json", &image); err != nil {
			fail(w, 409, "Configured Storage Node image is unavailable")
			return
		}
		payload := d.nodePayload(t, image.ID, network.ID, provision.Seeds, settings)
		if _, err := d.engine(ctx, http.MethodPost, "/containers/create?name="+url.QueryEscape(name), payload); err != nil {
			dockerFailure(w, err)
			return
		}
		c, err = d.inspect(ctx, name)
	}
	if err != nil {
		dockerFailure(w, err)
		return
	}
	if !d.matches(c, t) || c.Config.Labels[operationLabel] != t.Operation {
		fail(w, 409, "Container identity is already in use")
		return
	}
	if !c.State.Running {
		if c.State.Status != "created" {
			fail(w, 409, "Existing process exited; choose a new Raft identity")
			return
		}
		if _, err := d.engine(ctx, http.MethodPost, "/containers/"+c.ID+"/start", nil); err != nil {
			dockerFailure(w, err)
			return
		}
	}
	respond(w, 200, map[string]string{"id": c.ID})
}

func (d *dockerProvider) nodePayload(t nodeTemplate, imageID, networkID string, seeds []seedPeer, settings storageStatus) map[string]any {
	cmd := []string{"--join", "--node-id=" + t.Node, "--peer-id=" + t.Peer,
		"--region=" + t.Region, "--group-id=" + t.Group, "--cp-addr=cp-api:28081", "--heartbeat-interval=1s",
		"--grpc-listen=0.0.0.0:28091", "--raft-listen=0.0.0.0:28191",
		"--max-bytes=" + strconv.FormatInt(settings.Store.MaxBytes, 10),
		"--max-versions=" + strconv.Itoa(settings.Store.MaxVersions),
		"--replication-outbox-limit=" + strconv.Itoa(settings.Replication.OutboxLimit),
		"--replication-outbox-bytes-limit=" + strconv.FormatInt(settings.Replication.OutboxBytesLimit, 10),
		"--replication-read-lag-limit=" + strconv.Itoa(settings.Replication.ReadLagLimit),
		"--peer=" + strings.Join([]string{t.Peer, t.Node, t.clientAddr(), t.raftAddr()}, ",")}
	for _, seed := range seeds {
		peer := nodeTemplate{Peer: seed.Peer, Node: seed.Node}
		cmd = append(cmd, "--peer="+strings.Join([]string{peer.Peer, peer.Node, peer.clientAddr(), peer.raftAddr()}, ","))
	}
	for _, target := range settings.Replication.TargetRegions {
		cmd = append(cmd, "--replication-target-region="+target)
	}
	if settings.Replication.SourceRegion != "" {
		cmd = append(cmd, "--replication-source-region="+settings.Replication.SourceRegion,
			"--replication-source-group="+settings.Replication.SourceGroupID)
	}
	return map[string]any{
		"Image": imageID, "Entrypoint": []string{"/storage-node"}, "Cmd": cmd, "User": "65532:65532",
		"ExposedPorts": map[string]struct{}{"28091/tcp": {}, "28191/tcp": {}},
		"Labels":       map[string]string{projectLabel: d.cfg.Project, managedLabel: "true", nodeLabel: t.Node, groupLabel: t.Group, peerLabel: t.Peer, operationLabel: t.Operation},
		"HostConfig": map[string]any{"NetworkMode": d.cfg.Network, "ReadonlyRootfs": true,
			"Memory": t.MemoryMiB << 20, "MemorySwap": t.MemoryMiB << 20, "NanoCpus": t.CPUMilli * 1_000_000, "PidsLimit": 128,
			"CapDrop": []string{"ALL"}, "SecurityOpt": []string{"no-new-privileges"},
			"RestartPolicy": map[string]string{"Name": "no"},
			"LogConfig":     map[string]any{"Type": "json-file", "Config": map[string]string{"max-size": "2m", "max-file": "2"}}},
		"NetworkingConfig": map[string]any{"EndpointsConfig": map[string]any{d.cfg.Network: map[string]any{"NetworkID": networkID, "Aliases": []string{t.Node}}}},
	}
}

func (d *dockerProvider) ready(w http.ResponseWriter, r *http.Request) {
	var provision provisionRequest
	if !decode(w, r, &provision) {
		return
	}
	t := provision.nodeTemplate
	if !t.validIdentity() {
		fail(w, 400, "Invalid node identity")
		return
	}
	c, err := d.projectStorage(r.Context(), t.Node)
	if err != nil {
		dockerFailure(w, err)
		return
	}
	args := append(slices.Clone(c.Config.Entrypoint), c.Config.Cmd...)
	if !slices.Contains(args, "--join") {
		fail(w, 409, "Storage Node did not start in join mode")
		return
	}
	node, err := d.storageStatus(r.Context(), c, t, seedPeer{t.Node, t.Peer})
	if err != nil || node.Member || node.IsLearner {
		fail(w, 409, "Storage Node did not confirm a fresh join identity")
		return
	}
	leader, err := d.leaderSettings(r.Context(), provision)
	if err != nil {
		fail(w, 409, err.Error())
		return
	}
	if leader.Store != node.Store || !leader.Replication.equal(node.Replication) {
		fail(w, 409, "Storage Node Store or replication settings differ from the leader")
		return
	}
	respond(w, 200, map[string]string{"id": c.ID})
}

func (d *dockerProvider) projectStorage(ctx context.Context, node string) (dockerInspect, error) {
	containers, err := d.containers(ctx)
	if err != nil {
		return dockerInspect{}, err
	}
	for _, item := range containers {
		if item.Labels[nodeLabel] == node || item.Labels["com.docker.compose.service"] == node {
			return d.inspect(ctx, item.ID)
		}
	}
	return dockerInspect{}, engineError(404)
}

func (d *dockerProvider) storageStatus(ctx context.Context, c dockerInspect, t nodeTemplate, peer seedPeer) (storageStatus, error) {
	var result storageStatus
	network, ok := c.NetworkSettings.Networks[d.cfg.Network]
	args := append(slices.Clone(c.Config.Entrypoint), c.Config.Cmd...)
	if !ok || net.ParseIP(network.IPAddress) == nil || !c.State.Running ||
		!slices.Contains(args, "/storage-node") || !slices.Contains(args, "--node-id="+peer.Node) {
		return result, errors.New("Storage Node process is unavailable on the project network")
	}
	client := &http.Client{Timeout: time.Second, CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }}
	endpoint := "http://" + net.JoinHostPort(network.IPAddress, "28191") + "/status"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return result, fmt.Errorf("configure readiness check: %w", err)
	}
	if err := getJSON(req, client, &result); err != nil {
		return result, fmt.Errorf("read Storage Node status: %w", err)
	}
	if !result.Running || result.NodeID != peer.Node || result.GroupID != t.Group || result.RegionID != t.Region ||
		strconv.FormatUint(result.PeerID, 10) != peer.Peer || result.Store.MaxBytes <= 0 ||
		result.Store.MaxVersions <= 0 || result.Replication.OutboxLimit <= 0 {
		return result, errors.New("Storage Node identity or settings do not match the group")
	}
	return result, nil
}

func (d *dockerProvider) leaderSettings(ctx context.Context, provision provisionRequest) (storageStatus, error) {
	if !identifier.MatchString(provision.Leader.Node) {
		return storageStatus{}, errors.New("Leader has no supported project identity")
	}
	container, err := d.projectStorage(ctx, provision.Leader.Node)
	if err != nil {
		return storageStatus{}, errors.New("Leader container is unavailable in this project")
	}
	current, err := d.storageStatus(ctx, container, provision.nodeTemplate, provision.Leader)
	if err != nil || !current.Member || current.Role != "StateLeader" {
		return storageStatus{}, errors.New("Leader did not confirm live Storage Node settings")
	}
	if !current.Replication.supported(provision.Region) {
		return storageStatus{}, errors.New("Leader replication settings do not match the demo template")
	}
	return current, nil
}

func (d *dockerProvider) cleanup(w http.ResponseWriter, r *http.Request) {
	if !d.cfg.Writes {
		fail(w, 403, "Docker mutations are disabled")
		return
	}
	var t nodeTemplate
	if !decode(w, r, &t) {
		return
	}
	if !t.validIdentity() {
		fail(w, 400, "Invalid node identity")
		return
	}
	c, err := d.inspect(r.Context(), d.nodeName(t))
	if errors.Is(err, engineError(404)) {
		respond(w, 200, map[string]string{"state": "already absent"})
		return
	}
	if err != nil {
		dockerFailure(w, err)
		return
	}
	if !d.matches(c, t) {
		fail(w, 409, "Cleanup requires exact managed container identity")
		return
	}
	if c.State.Running {
		if _, err := d.engine(r.Context(), http.MethodPost, "/containers/"+c.ID+"/stop?t=3", nil); err != nil && !errors.Is(err, engineError(304)) {
			dockerFailure(w, err)
			return
		}
	}
	if _, err := d.engine(r.Context(), http.MethodDelete, "/containers/"+c.ID, nil); err != nil && !errors.Is(err, engineError(404)) {
		dockerFailure(w, err)
		return
	}
	respond(w, 200, map[string]string{"state": "removed"})
}

func (s *Server) providerRequest(ctx context.Context, method, path string, payload any) (*http.Request, error) {
	if s.cfg.Provisioner == "" {
		return nil, errors.New("Docker provisioner not configured")
	}
	var data []byte
	if payload != nil {
		var err error
		data, err = json.Marshal(payload)
		if err != nil {
			return nil, fmt.Errorf("encode provisioner request: %w", err)
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, s.cfg.Provisioner+path, bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("configure provisioner request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+s.cfg.ProviderToken)
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	return req, nil
}

func (s *Server) providerGet(ctx context.Context, path string, dest any) error {
	req, err := s.providerRequest(ctx, http.MethodGet, path, nil)
	if err != nil {
		return err
	}
	return getJSON(req, s.http, dest)
}

func (s *Server) providerPost(ctx context.Context, path string, payload any) error {
	req, err := s.providerRequest(ctx, http.MethodPost, path, payload)
	if err != nil {
		return err
	}
	// Provisioning can include several daemon requests and a process probe.
	// The short observation timeout is appropriate for polling, while a
	// lifecycle request uses its own bounded budget inside the workflow.
	client := &http.Client{Timeout: 14 * time.Second, CheckRedirect: s.http.CheckRedirect, Transport: s.http.Transport}
	res, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("provisioner unavailable: %w", err)
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		var out struct {
			Error string `json:"error"`
		}
		if json.NewDecoder(http.MaxBytesReader(nil, res.Body, 8192)).Decode(&out) == nil && out.Error != "" {
			return errors.New(out.Error)
		}
		return fmt.Errorf("provisioner returned HTTP %d", res.StatusCode)
	}
	return nil
}

func (s *Server) infrastructure(w http.ResponseWriter, r *http.Request) {
	resource, id := r.PathValue("resource"), r.PathValue("id")
	endpoint := "/" + resource
	if id != "" {
		if !dockerID.MatchString(id) || (resource != "inspect" && resource != "logs" && resource != "stats") {
			fail(w, 400, "Invalid Docker resource")
			return
		}
		endpoint = "/containers/" + id + "/" + resource
		if resource == "logs" {
			query := url.Values{"tail": {r.URL.Query().Get("tail")}, "stream": {r.URL.Query().Get("stream")}}
			endpoint += "?" + query.Encode()
		}
	} else if resource != "networks" && resource != "volumes" && resource != "containers" {
		fail(w, 404, "Unknown infrastructure resource")
		return
	}
	var data json.RawMessage
	if err := s.providerGet(r.Context(), endpoint, &data); err != nil {
		fail(w, 503, "Docker data unavailable")
		return
	}
	respond(w, 200, data)
}
