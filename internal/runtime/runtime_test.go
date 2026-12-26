package runtime

import (
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
)

func TestValidate(t *testing.T) {
	tests := []struct {
		name string
		spec Spec
		ok   bool
	}{
		{"valid", Spec{Hostname: "box", Command: []string{"/bin/sh"}}, true},
		{"no command", Spec{Hostname: "box"}, false},
		{"image provides the command", Spec{Hostname: "box", Image: "app"}, true},
		{"empty command", Spec{Hostname: "box", Command: []string{""}}, false},
		{"no hostname", Spec{Command: []string{"sh"}}, false},
		{"longest hostname", Spec{Hostname: strings.Repeat("a", 64), Command: []string{"sh"}}, true},
		{"limits", Spec{Hostname: "box", Image: "app", Limits: Limits{500, 256}}, true},
		{"port", Spec{Hostname: "box", Image: "app", Port: Port{22000, 8080}}, true},
		{"last port", Spec{Hostname: "box", Image: "app", Port: Port{22099, 1}}, true},
		{"port without image", Spec{Hostname: "box", Command: []string{"sh"}, Port: Port{22000, 8080}}, false},
		{"host port below range", Spec{Hostname: "box", Image: "app", Port: Port{21999, 8080}}, false},
		{"host port above range", Spec{Hostname: "box", Image: "app", Port: Port{22100, 8080}}, false},
		{"no application port", Spec{Hostname: "box", Image: "app", Port: Port{Host: 22000}}, false},
		{"negative CPU", Spec{Hostname: "box", Image: "app", Limits: Limits{CPUMilli: -1}}, false},
		{"CPU below the kernel's minimum", Spec{Hostname: "box", Image: "app", Limits: Limits{CPUMilli: 9}}, false},
		{"negative memory", Spec{Hostname: "box", Image: "app", Limits: Limits{MemoryMiB: -1}}, false},
		{"hostname too long", Spec{Hostname: strings.Repeat("a", 65), Command: []string{"sh"}}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.spec.validate(); (err == nil) != tt.ok {
				t.Fatalf("validate() = %v, want ok = %v", err, tt.ok)
			}
		})
	}
}

func TestExitCode(t *testing.T) {
	for script, want := range map[string]int{
		"exit 0":        0,
		"exit 7":        7,
		"kill -KILL $$": 137,
		"kill -TERM $$": 143,
	} {
		cmd := exec.Command("/bin/sh", "-c", script)
		cmd.Run()
		if got := exitCode(cmd.ProcessState.Sys().(syscall.WaitStatus)); got != want {
			t.Errorf("%q: exit code %d, want %d", script, got, want)
		}
	}
}

func TestLookupCode(t *testing.T) {
	plain := t.TempDir() + "/plain"
	if err := os.WriteFile(plain, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	for command, want := range map[string]int{
		"aether-no-such-command": ExitNotFound,
		"/no/such/command":       ExitNotFound,
		plain:                    ExitCannotExecute,
	} {
		_, err := exec.LookPath(command)
		if err == nil {
			t.Fatalf("%s: expected an error", command)
		}
		if got := lookupCode(err); got != want {
			t.Errorf("%s: exit code %d, want %d", command, got, want)
		}
	}
}

func TestInitRefusesOutsideNamespace(t *testing.T) {
	before, _ := os.Hostname()
	code, err := Init()
	if err == nil || code != ExitSetupFailed {
		t.Fatalf("Init() = %d, %v, want a refusal", code, err)
	}
	if after, _ := os.Hostname(); after != before {
		t.Fatalf("hostname changed from %q to %q", before, after)
	}
}
