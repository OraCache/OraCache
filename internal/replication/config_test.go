package replication

import "testing"

func TestNormalizeConfig(t *testing.T) {
	for _, tt := range []struct {
		name      string
		rc        Config
		wantError bool
	}{
		{name: "disabled"},
		{name: "source defaults", rc: Config{TargetRegion: "b"}},
		{name: "source explicit limit", rc: Config{TargetRegion: "b", OutboxLimit: 2}},
		{name: "destination", rc: Config{SourceRegion: "b", SourceGroupID: "b/0/1"}},
		{name: "negative limit", rc: Config{OutboxLimit: -1}, wantError: true},
		{name: "target is own region", rc: Config{TargetRegion: "a"}, wantError: true},
		{name: "both directions", rc: Config{TargetRegion: "b", SourceRegion: "c", SourceGroupID: "c/0/1"}, wantError: true},
		{name: "outgoing with source group", rc: Config{TargetRegion: "b", SourceGroupID: "b/0/1"}, wantError: true},
		{name: "missing source group", rc: Config{SourceRegion: "b"}, wantError: true},
		{name: "missing source region", rc: Config{SourceGroupID: "b/0/1"}, wantError: true},
		{name: "source is own region", rc: Config{SourceRegion: "a", SourceGroupID: "a/0/other"}, wantError: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.rc.Normalize("a")
			if (err != nil) != tt.wantError {
				t.Fatalf("unexpected validation result: %v", err)
			}
			if tt.wantError {
				return
			}
			want := tt.rc
			if want.OutboxLimit == 0 {
				want.OutboxLimit = 10000
			}
			if got != want {
				t.Fatalf("config = %+v, want %+v", got, want)
			}
		})
	}
}
