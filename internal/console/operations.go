package console

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"sync"
	"time"

	cp "github.com/OraCache/oracache/gen/controlplane/v1"
	pb "github.com/OraCache/oracache/gen/membership/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	pending  = "Pending"
	unknown  = "Waiting for confirmation"
	failed   = "Failed"
	complete = "Completed"
)

var operationIDPattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9-]{7,63}$`)

func validOperationID(id string) bool { return operationIDPattern.MatchString(id) }

type operationRequest struct {
	nodeTemplate
	Partition uint32 `json:"partition"`
	Action    string `json:"action"`
	Mode      string `json:"mode,omitempty"`
	Remove    string `json:"remove,omitempty"`
	Cleanup   bool   `json:"cleanup,omitempty"`
}

type operationStep struct {
	At      time.Time `json:"at"`
	Message string    `json:"message"`
}

type operation struct {
	Request     operationRequest `json:"request"`
	State       string           `json:"state"`
	Created     time.Time        `json:"created"`
	Updated     time.Time        `json:"updated"`
	Steps       []operationStep  `json:"steps"`
	Error       string           `json:"error,omitempty"`
	RemovedNode string           `json:"removed_node,omitempty"`
	Index       string           `json:"index,omitempty"`
}

type journal struct {
	mu    sync.Mutex
	file  string
	items []operation
}

func openJournal(file string) (*journal, error) {
	j := &journal{file: file, items: []operation{}}
	if file == "" {
		return nil, errors.New("operation journal path required")
	}
	if err := os.MkdirAll(filepath.Dir(file), 0700); err != nil {
		return nil, fmt.Errorf("create operation directory: %w", err)
	}
	data, err := os.ReadFile(file)
	if errors.Is(err, os.ErrNotExist) {
		return j, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read operation journal: %w", err)
	}
	if err := json.Unmarshal(data, &j.items); err != nil {
		return nil, fmt.Errorf("decode operation journal: %w", err)
	}
	for i, op := range j.items {
		if op.State != failed && op.State != complete && op.State != unknown {
			op.State = unknown
			op.Updated = time.Now().UTC()
			op.Error = "Console restarted. Retry the same operation to reconcile its outcome."
			j.items[i] = op
		}
	}
	if err := j.persist(j.items); err != nil {
		return nil, err
	}
	return j, nil
}

func (j *journal) list() []operation {
	j.mu.Lock()
	defer j.mu.Unlock()
	return slices.Clone(j.items)
}

func (j *journal) store(op operation) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	next := slices.Clone(j.items)
	index := slices.IndexFunc(next, func(item operation) bool { return item.Request.Operation == op.Request.Operation })
	if index >= 0 {
		next[index] = op
	} else {
		next = append([]operation{op}, next...)
	}
	if len(next) > 160 {
		last := len(next) - 1
		for last >= 0 && next[last].State != complete && next[last].State != failed {
			last--
		}
		if last < 0 {
			return errors.New("operation journal is full")
		}
		next = slices.Delete(next, last, last+1)
	}
	if err := j.persist(next); err != nil {
		return err
	}
	j.items = next
	return nil
}

func (j *journal) persist(items []operation) error {
	file, err := os.CreateTemp(filepath.Dir(j.file), ".operations-*")
	if err != nil {
		return fmt.Errorf("create journal checkpoint: %w", err)
	}
	defer os.Remove(file.Name())
	if err := json.NewEncoder(file).Encode(items); err != nil {
		_ = file.Close()
		return fmt.Errorf("encode journal checkpoint: %w", err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return fmt.Errorf("sync journal checkpoint: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close journal checkpoint: %w", err)
	}
	if err := os.Rename(file.Name(), j.file); err != nil {
		return fmt.Errorf("publish journal checkpoint: %w", err)
	}
	dir, err := os.Open(filepath.Dir(j.file))
	if err != nil {
		return fmt.Errorf("open journal directory: %w", err)
	}
	defer dir.Close()
	if err := dir.Sync(); err != nil {
		return fmt.Errorf("sync journal directory: %w", err)
	}
	return nil
}

func (s *Server) listOperations(w http.ResponseWriter, _ *http.Request) {
	respond(w, 200, s.journal.list())
}

func (s *Server) submitOperation(w http.ResponseWriter, r *http.Request) {
	if !s.cfg.WriteEnabled {
		fail(w, 403, "Membership operations are disabled")
		return
	}
	var req operationRequest
	if !decode(w, r, &req) {
		return
	}
	if !s.validOperation(req) {
		fail(w, 400, "Invalid lifecycle operation")
		return
	}
	if (req.Mode == "docker" || req.Cleanup) && !s.cfg.DockerWrites {
		fail(w, 403, "Docker mutations are disabled")
		return
	}
	// Admission and enqueue are serialized separately from the workflow's journal writes.
	s.mu.Lock()
	defer s.mu.Unlock()
	var existing *operation
	for _, op := range s.journal.list() {
		if op.Request.Operation == req.Operation {
			if op.Request != req {
				fail(w, 409, "Operation ID is already bound to another request")
				return
			}
			if op.State != unknown && op.State != failed {
				respond(w, 200, op)
				return
			}
			existing = &op
		} else if op.Request.Group == req.Group && op.Request.Region == req.Region &&
			op.State != complete && op.State != failed {
			fail(w, 409, "This group has an unfinished operation")
			return
		}
	}
	if len(s.work) == cap(s.work) {
		fail(w, 429, "Operation queue is full")
		return
	}
	now := time.Now().UTC()
	op := operation{Request: req, Created: now, Updated: now, State: pending}
	if existing != nil {
		op = *existing
		op.State = pending
		op.Error = ""
		op.Updated = now
	}
	if err := s.journal.store(op); err != nil {
		fail(w, 503, "Operation journal unavailable")
		return
	}
	s.work <- req
	respond(w, 202, op)
}

func (s *Server) validOperation(req operationRequest) bool {
	peer, err := strconv.ParseUint(req.Peer, 10, 64)
	_, regionExists := s.regions[req.Region]
	if !validOperationID(req.Operation) || !regionExists || len(req.Group) == 0 || len(req.Group) > 256 ||
		err != nil || peer == 0 {
		return false
	}
	switch req.Action {
	case "add-learner":
		return req.validIdentity() && req.Partition == 0 && req.Remove == "" && !req.Cleanup &&
			(req.Mode == "attach" || req.Mode == "docker" && req.resourceLimitsValid())
	case "promote":
		return req.Mode == "" && req.Remove == "" && !req.Cleanup
	case "remove":
		return req.Mode == "" && req.Remove == ""
	case "replace":
		out, err := strconv.ParseUint(req.Remove, 10, 64)
		return req.Mode == "" && err == nil && out > 0 && out != peer
	default:
		return false
	}
}

func (s *Server) runOperations(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case req := <-s.work:
			for _, op := range s.journal.list() {
				if op.Request.Operation == req.Operation {
					runCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
					s.execute(runCtx, op)
					cancel()
					break
				}
			}
		}
	}
}

func (s *Server) stage(op *operation, state, message string) error {
	op.State = state
	op.Updated = time.Now().UTC()
	if len(op.Steps) >= 32 {
		op.Steps = op.Steps[len(op.Steps)-31:]
	}
	op.Steps = append(slices.Clone(op.Steps), operationStep{op.Updated, message})
	return s.journal.store(*op)
}

func (s *Server) execute(ctx context.Context, op operation) {
	state, err := s.executeMembership(ctx, &op)
	if err != nil {
		op.Error = err.Error()
	}
	if storeErr := s.stage(&op, state, state); storeErr != nil {
		// The last durable in-progress state is deliberately kept for reconciliation.
		return
	}
}

func (s *Server) confirmedCP(ctx context.Context, req operationRequest) (*cp.GroupMembership, error) {
	call, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	view, err := s.cp.GetConfig(call, liveViewRequest())
	if err != nil {
		return nil, errors.New("Control Plane unavailable")
	}
	config := view.GetConfig()
	for _, g := range config.GetMemberships() {
		if g.GetRegion() == req.Region && g.GetPartitionId() == req.Partition && g.GetGroupId() == req.Group && !g.GetJoint() && g.GetConfirmed() {
			return g, nil
		}
	}
	return nil, errors.New("Control Plane has no confirmed stable membership for this group")
}

func memberByID(m *pb.Membership, id uint64) *pb.Member {
	for _, member := range m.GetMembers() {
		if member.GetPeer().GetId() == id {
			return member
		}
	}
	return nil
}

func operationApplied(req operationRequest, m *pb.Membership, peer, out uint64) bool {
	if m == nil || m.GetJoint() || m.GetGroupId() != req.Group {
		return false
	}
	member := memberByID(m, peer)
	removed := func(id uint64) bool { return memberByID(m, id) == nil && slices.Contains(m.GetRemovedIds(), id) }
	switch req.Action {
	case "add-learner":
		p := member.GetPeer()
		return p.GetId() == peer && p.GetNodeId() == req.Node && p.GetAddress() == req.clientAddr() &&
			p.GetRaftAddress() == req.raftAddr() && (member.GetLearner() || member.GetVoter())
	case "promote":
		return member.GetVoter() && !member.GetLearner()
	case "remove":
		return removed(peer)
	case "replace":
		return member.GetVoter() && removed(out)
	default:
		return false
	}
}

func (s *Server) executeMembership(ctx context.Context, op *operation) (string, error) {
	req := op.Request
	peer, _ := strconv.ParseUint(req.Peer, 10, 64)
	out, _ := strconv.ParseUint(req.Remove, 10, 64)
	memberAPI := s.regions[req.Region].membership
	get := func() (*pb.Membership, error) {
		call, cancel := context.WithTimeout(ctx, 4*time.Second)
		defer cancel()
		return memberAPI.GetMembership(call, &pb.GetMembershipRequest{GroupId: req.Group, Region: req.Region, PartitionId: req.Partition})
	}
	if _, err := s.confirmedCP(ctx, req); err != nil {
		return unknown, err
	}
	membership, err := get()
	if err != nil {
		return unknown, fmt.Errorf("Read membership: %s", status.Code(err))
	}
	if !operationApplied(req, membership, peer, out) {
		if membership.GetJoint() {
			return unknown, errors.New("Joint membership is still changing")
		}
		if req.Action == "add-learner" {
			if memberByID(membership, peer) != nil || slices.Contains(membership.GetRemovedIds(), peer) {
				return failed, errors.New("The requested peer ID is already in use or retired")
			}
			for _, m := range membership.GetMembers() {
				if m.GetLearner() || m.GetPeer().GetNodeId() == req.Node {
					return failed, errors.New("Group has a learner or this node ID is already in use")
				}
			}
			template := provisionRequest{nodeTemplate: req.nodeTemplate}
			for _, member := range membership.GetMembers() {
				p := member.GetPeer()
				identity := nodeTemplate{Node: p.GetNodeId()}
				if p.GetAddress() != identity.clientAddr() || p.GetRaftAddress() != identity.raftAddr() {
					return failed, errors.New("Existing members do not match the Docker project address template")
				}
				seed := seedPeer{Node: p.GetNodeId(), Peer: strconv.FormatUint(p.GetId(), 10)}
				template.Seeds = append(template.Seeds, seed)
				if p.GetId() == membership.GetLeaderId() {
					template.Leader = seed
				}
			}
			if template.Leader.Node == "" {
				return unknown, errors.New("Raft did not report a leader identity")
			}
			if req.Mode == "docker" {
				if err := s.stage(op, "Provisioning", "Creating or resuming the fixed Docker template"); err != nil {
					return unknown, err
				}
				if err := s.providerPost(ctx, "/nodes", template); err != nil {
					return unknown, err
				}
			}
			if err := s.stage(op, "Waiting for process", "Checking process identity on the project network"); err != nil {
				return unknown, err
			}
			var probeErr error
			for attempt := 0; attempt < 8; attempt++ {
				probeErr = s.providerPost(ctx, "/nodes/ready", template)
				if probeErr == nil || !pause(ctx, time.Second) {
					break
				}
			}
			if probeErr != nil {
				return unknown, probeErr
			}
		}
		if req.Action == "remove" || req.Action == "replace" {
			removedID := peer
			if req.Action == "replace" {
				removedID = out
			}
			removed := memberByID(membership, removedID).GetPeer()
			if removed == nil {
				return failed, errors.New("Selected member does not exist")
			}
			op.RemovedNode = removed.GetNodeId()
		}
		if err := s.stage(op, "Applying membership", req.Action+" via the regional Gateway"); err != nil {
			return unknown, err
		}
		change := &pb.ChangeMembershipRequest{GroupId: req.Group, Region: req.Region, PartitionId: req.Partition,
			OperationId: req.Operation, Action: req.Action, PeerId: peer, RemoveId: out}
		if req.Action == "add-learner" {
			change.PeerId = 0
			change.Peer = &pb.Peer{
				Id: peer, NodeId: req.Node, Address: req.clientAddr(), RaftAddress: req.raftAddr()}
		}
		call, cancel := context.WithTimeout(ctx, 12*time.Second)
		result, err := memberAPI.ChangeMembership(call, change)
		cancel()
		if err != nil {
			switch status.Code(err) {
			case codes.InvalidArgument, codes.FailedPrecondition, codes.PermissionDenied:
				return failed, errors.New(status.Convert(err).Message())
			default:
				return unknown, fmt.Errorf("Membership RPC %s. Retry with the same operation ID to reconcile", status.Code(err))
			}
		}
		op.Index = strconv.FormatUint(result.GetChangeIndex(), 10)
	}
	if err := s.stage(op, "Verifying", "Waiting for stable Raft membership and fresh Control Plane observation"); err != nil {
		return unknown, err
	}
	for ctx.Err() == nil {
		current, err := get()
		view, cpErr := s.confirmedCP(ctx, req)
		if err == nil && cpErr == nil && operationApplied(req, current, peer, out) &&
			view.GetTerm() == current.GetTerm() && view.GetConfigIndex() >= current.GetIndex() {
			op.Index = strconv.FormatUint(current.GetIndex(), 10)
			if req.Cleanup {
				if op.RemovedNode == "" {
					return unknown, errors.New("Removed member identity is unavailable for cleanup")
				}
				if slices.ContainsFunc(current.GetMembers(), func(m *pb.Member) bool { return m.GetPeer().GetNodeId() == op.RemovedNode }) ||
					slices.ContainsFunc(view.GetMembers(), func(m *cp.GroupMember) bool { return m.GetNodeId() == op.RemovedNode }) {
					return unknown, errors.New("A current member uses the removed container's node identity; container retained")
				}
				removeID := req.Peer
				if req.Action == "replace" {
					removeID = req.Remove
				}
				if err := s.cleanupAfterRemoval(ctx, op, removeID); err != nil {
					return unknown, err
				}
			}
			if req.Action == "add-learner" {
				if err := s.stage(op, "Membership confirmed", "Learner admitted. Check applied indices before requesting promotion"); err != nil {
					return unknown, err
				}
			}
			return complete, nil
		}
		if !pause(ctx, 1500*time.Millisecond) {
			break
		}
	}
	return unknown, errors.New("Timed out waiting for confirmed membership. Retry to reconcile.")
}

func (s *Server) cleanupAfterRemoval(ctx context.Context, op *operation, peer string) error {
	for _, region := range s.cfg.Regions {
		var routes struct {
			Revision uint64                             `json:"revision"`
			Read     map[string]struct{ NodeID string } `json:"read_routes"`
			Write    map[string]struct{ NodeID string } `json:"write_routes"`
		}
		if region.Routes == "" || s.fetch(ctx, region.Routes, &routes) != nil || routes.Revision == 0 {
			return errors.New("Gateway routing observation unavailable; container retained")
		}
		for _, set := range []map[string]struct{ NodeID string }{routes.Read, routes.Write} {
			for _, route := range set {
				if route.NodeID == op.RemovedNode {
					return errors.New("Gateway still routes to the member; container retained")
				}
			}
		}
	}
	if err := s.stage(op, "Cleaning up", "Stopping and removing the exact managed container"); err != nil {
		return err
	}
	t := op.Request.nodeTemplate
	t.Node, t.Peer = op.RemovedNode, peer
	return s.providerPost(ctx, "/nodes/cleanup", t)
}

func pause(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
