package loadbenchmark

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
)

// DeploymentConfiguration is the manager's bounded requested stand geometry.
type DeploymentConfiguration struct {
	Regions         int `json:"regions"`
	Partitions      int `json:"partitions"`
	Replicas        int `json:"replicas"`
	Gateways        int `json:"gateways"`
	ProfileCount    int `json:"profile_count"`
	SharedBuffersMB int `json:"shared_buffers_mb"`
}

// DeploymentReceipt links archived measurements to a managed image/build and
// requested stand configuration. Actual observations live separately in Run.
type DeploymentReceipt struct {
	ReceiptID      string                  `json:"receipt_id"`
	SourceRevision string                  `json:"source_revision"`
	SourceDirty    bool                    `json:"source_dirty"`
	Requested      DeploymentConfiguration `json:"requested"`
}

var deploymentIDPattern = regexp.MustCompile("^[a-f0-9]{32}$")
var deploymentRevisionPattern = regexp.MustCompile("^([a-f0-9]{40}|[a-f0-9]{64})$")

func validDeploymentConfig(c DeploymentConfiguration) bool {
	return c.Regions >= 1 && c.Regions <= 4 && (c.Partitions == 1 || c.Partitions == 2 || c.Partitions == 4) && (c.Replicas == 1 || c.Replicas == 3) && (c.Gateways == 1 || c.Gateways == 2) && c.Regions*c.Partitions*c.Replicas <= 12 && (c.ProfileCount == 10000 || c.ProfileCount == 100000 || c.ProfileCount == 1000000) && (c.SharedBuffersMB == 16 || c.SharedBuffersMB == 32 || c.SharedBuffersMB == 64 || c.SharedBuffersMB == 128 || c.SharedBuffersMB == 256)
}

// ConfigureDeployment accepts immutable manager metadata only at startup,
// never from a browser benchmark request.
func (s *Service) ConfigureDeployment(raw string) error {
	if raw == "" {
		return nil
	}
	if len(raw) > 4096 {
		return errors.New("deployment receipt exceeds maximum size")
	}
	var wire struct {
		ReceiptID      string                  `json:"receipt_id"`
		SourceRevision string                  `json:"source_revision"`
		SourceDirty    *bool                   `json:"source_dirty"`
		Requested      DeploymentConfiguration `json:"requested"`
	}
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&wire); err != nil || !errors.Is(dec.Decode(new(json.RawMessage)), io.EOF) {
		return errors.New("invalid deployment receipt JSON")
	}
	if !deploymentIDPattern.MatchString(wire.ReceiptID) || !deploymentRevisionPattern.MatchString(wire.SourceRevision) || wire.SourceDirty == nil || !validDeploymentConfig(wire.Requested) || s.profileCount != wire.Requested.ProfileCount {
		return errors.New("deployment receipt does not match allowed stand configuration")
	}
	s.deployment = &DeploymentReceipt{ReceiptID: wire.ReceiptID, SourceRevision: wire.SourceRevision, SourceDirty: *wire.SourceDirty, Requested: wire.Requested}
	return nil
}

func (d *DeploymentReceipt) verifyDatabase(db DatabaseConfig) error {
	if d == nil {
		return nil
	}
	if db.ProfileCount != d.Requested.ProfileCount || db.SharedBuffersBytes != int64(d.Requested.SharedBuffersMB)*1024*1024 {
		return errors.New("observed database differs from managed deployment receipt")
	}
	return nil
}

func (d *DeploymentReceipt) verifyTopology(t *Topology) error {
	if d == nil {
		return nil
	}
	c := d.Requested
	if t == nil || !t.Ready || len(t.Regions) != c.Regions || int(t.PartitionCount) != c.Partitions {
		return errors.New("observed topology differs from managed deployment receipt")
	}
	for _, r := range t.Regions {
		if len(r.Gateways) != c.Gateways || len(r.Partitions) != c.Partitions {
			return fmt.Errorf("region %s differs from managed deployment receipt", r.ID)
		}
		for _, p := range r.Partitions {
			if len(p.Replicas) != c.Replicas {
				return fmt.Errorf("region %s partition %d replica count differs from managed deployment receipt", r.ID, p.ID)
			}
		}
	}
	return nil
}
