package cpconfig_test

import (
	"github.com/OraCache/oracache/internal/cpconfig/cpconfigtest"
	"github.com/OraCache/oracache/internal/warmup"
	"testing"
)

func TestInitialShards(t *testing.T) {
	c := cpconfigtest.ConfigWithCount(1, 4)
	c.BucketCount = 128
	if got, err := c.BootstrapShards(); err != nil || got != 1 {
		t.Fatalf("implicit bootstrap: %d %v", got, err)
	}
	c.InitialShards = 2
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	if got, err := c.BootstrapShards(); err != nil || got != 2 {
		t.Fatalf("explicit bootstrap: %d %v", got, err)
	}
	for _, n := range []uint32{3, 8} {
		c.InitialShards = n
		if c.Validate() == nil {
			t.Fatalf("accepted %d initial shards", n)
		}
	}
	c.InitialShards = 2
	c.BucketCount = 0
	if c.Validate() == nil {
		t.Fatal("accepted initial_shards with fixed routing")
	}
	c.BucketCount = 128
	for i := range c.Partitions {
		p := &c.Partitions[i]
		if p.PartitionID < 2 {
			p.GroupID = warmup.GroupID("seed", p.Region, p.PartitionID)
		}
	}
	for _, n := range []uint32{0, 2} {
		c.InitialShards = n
		if got, err := c.BootstrapShards(); err != nil || got != 2 {
			t.Fatalf("warmup: %d %v", got, err)
		}
	}
	c.InitialShards = 1
	if _, err := c.BootstrapShards(); err == nil {
		t.Fatal("accepted conflicting warmup")
	}
}
