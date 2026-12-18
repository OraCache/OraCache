package main

import (
	"flag"
	"io"
	"testing"
)

func TestShardIDFlag(t *testing.T) {
	for _, tt := range []struct {
		name    string
		args    []string
		want    uint32
		invalid bool
	}{
		{name: "default"},
		{name: "second partition", args: []string{"--shard-id=1"}, want: 1},
		{name: "max partition", args: []string{"--shard-id=127"}, want: 127},
		{name: "outside partition range", args: []string{"--shard-id=128"}, invalid: true},
		{name: "overflow", args: []string{"--shard-id=4294967296"}, invalid: true},
		{name: "negative", args: []string{"--shard-id=-1"}, invalid: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fs := flag.NewFlagSet("storage-node", flag.ContinueOnError)
			fs.SetOutput(io.Discard)
			var id uint32
			registerShardID(fs, &id)
			if err := fs.Parse(tt.args); (err != nil) != tt.invalid || id != tt.want {
				t.Fatalf("got id=%d, err=%v; want id=%d, invalid=%t", id, err, tt.want, tt.invalid)
			}
		})
	}
}
