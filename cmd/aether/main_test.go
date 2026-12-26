package main

import (
	"slices"
	"testing"
)

func TestParseRun(t *testing.T) {
	tests := []struct {
		name     string
		args     []string
		hostname string
		command  []string
		ok       bool
	}{
		{"default hostname", []string{"/bin/sh"}, "aether", []string{"/bin/sh"}, true},
		{"own hostname", []string{"--hostname", "box", "sh"}, "box", []string{"sh"}, true},
		{"flags after the command belong to it", []string{"ls", "--hostname", "x"}, "aether", []string{"ls", "--hostname", "x"}, true},
		{"separator", []string{"--", "ls", "-l"}, "aether", []string{"ls", "-l"}, true},
		{"image without command", []string{"--image", "app"}, "aether", nil, true},
		{"no command", nil, "", nil, false},
		{"unknown flag", []string{"--nope", "sh"}, "", nil, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			spec, _, err := parseRun(tt.args)
			if (err == nil) != tt.ok {
				t.Fatalf("parseRun() error = %v, want ok = %v", err, tt.ok)
			}
			if tt.ok && (spec.Hostname != tt.hostname || !slices.Equal(spec.Command, tt.command)) {
				t.Fatalf("parseRun() = %+v", spec)
			}
		})
	}
}

func TestParseRunLimits(t *testing.T) {
	spec, mode, err := parseRun([]string{"--cpu", "500", "--memory", "256", "--stats", "--detach", "sh"})
	if err != nil || spec.Limits.CPUMilli != 500 || spec.Limits.MemoryMiB != 256 || !mode.stats || !mode.detach {
		t.Fatalf("parseRun() = %+v, %v, %v", spec, mode, err)
	}
}

func TestParseNetworkAndPublish(t *testing.T) {
	rules, err := parseNetwork([]string{"up", "--database", "10.0.0.1:5432", "--proxy", "10.0.0.2", "--proxy", "10.0.0.3"})
	if err != nil || rules.Database.String() != "10.0.0.1:5432" || len(rules.Proxies) != 2 {
		t.Errorf("parseNetwork() = %+v, %v", rules, err)
	}
	for _, args := range [][]string{nil, {"down"}, {"up", "--database", "db:5432"}, {"up", "--proxy", "x"}, {"up", "extra"}} {
		if _, err := parseNetwork(args); err == nil {
			t.Errorf("accepted %q", args)
		}
	}
	spec, _, err := parseRun([]string{"--publish", "22001:8080", "--image", "app"})
	if err != nil || spec.Port.Host != 22001 || spec.Port.App != 8080 {
		t.Errorf("parseRun() = %+v, %v", spec, err)
	}
	for _, value := range []string{"22001", "a:b", "22001:"} {
		if _, _, err := parseRun([]string{"--publish", value, "--image", "app"}); err == nil {
			t.Errorf("accepted --publish %s", value)
		}
	}
}
