package profiledemo

import "testing"

func TestAllowedProfileCounts(t *testing.T) {
	for raw, want := range map[string]int{"": 10000, "10000": 10000, "100000": 100000, "1000000": 1000000} {
		got, err := ParseProfileCount(raw)
		if err != nil || got != want {
			t.Fatalf("size %q: %d, %v", raw, got, err)
		}
	}
	for _, raw := range []string{"1", "99999", "10000000", "invalid", "10000;DROP TABLE profiles"} {
		if _, err := ParseProfileCount(raw); err == nil {
			t.Fatalf("unsupported size %q", raw)
		}
	}
}
