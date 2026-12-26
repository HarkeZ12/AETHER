package runtime

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func writeImage(t *testing.T, manifest string) (root string) {
	t.Helper()
	root = t.TempDir()
	dir := filepath.Join(root, "images", "app")
	if err := os.MkdirAll(filepath.Join(dir, "rootfs"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "image.json"), []byte(manifest), 0o644); err != nil {
		t.Fatal(err)
	}
	return root
}

func TestFindImageReadsContractFixture(t *testing.T) {
	manifest, err := os.ReadFile("../../docs/fixtures/image.json")
	if err != nil {
		t.Fatal(err)
	}
	img, err := FindImage(writeImage(t, string(manifest)), "app")
	if err != nil {
		t.Fatal(err)
	}
	if img.Manifest.Command != "/app/Tickets" || img.uid != 10001 || img.gid != 10001 {
		t.Fatalf("got %+v", img)
	}
}

func TestLoadImageRejects(t *testing.T) {
	const valid = `{"command":"/a","args":[],"workdir":"/","user":"1:1","env":{}}`
	if _, err := FindImage(writeImage(t, valid), "app"); err != nil {
		t.Fatalf("valid manifest: %v", err)
	}
	for name, change := range map[string][2]string{
		"relative command": {`"/a"`, `"a"`},
		"relative workdir": {`"workdir":"/"`, `"workdir":"x"`},
		"root user":        {`"1:1"`, `"0:1"`},
		"root group":       {`"1:1"`, `"1:0"`},
		"named user":       {`"1:1"`, `"app:app"`},
		"missing group":    {`"1:1"`, `"1"`},
		"env name":         {`"env":{}`, `"env":{"A=B":"c"}`},
		"unknown field":    {`"args"`, `"arguments"`},
		"trailing data":    {`{}}`, `{}} {}`},
	} {
		t.Run(name, func(t *testing.T) {
			manifest := strings.Replace(valid, change[0], change[1], 1)
			if manifest == valid {
				t.Fatal("the case changes nothing")
			}
			if _, err := FindImage(writeImage(t, manifest), "app"); err == nil {
				t.Fatalf("accepted %s", manifest)
			}
		})
	}
}

func TestFindImageRejectsAlias(t *testing.T) {
	for _, alias := range []string{"", "..", ".staging", "../app", "a/b", "a,b", "a:b", "App"} {
		if _, err := FindImage(t.TempDir(), alias); err == nil || !strings.Contains(err.Error(), "invalid") {
			t.Errorf("alias %q: error %v", alias, err)
		}
	}
}

func TestImageEnvIsComplete(t *testing.T) {
	t.Setenv("AETHER_TEST_SECRET", "x")
	img := Image{Manifest: Manifest{Env: map[string]string{"A": "1"}}}
	if got := img.env("xterm", nil); !slices.Equal(got, []string{"A=1", "PATH=" + defaultPath, "TERM=xterm"}) {
		t.Fatalf("env %q", got)
	}
	img.Manifest.Env["PATH"] = "/app"
	if got := img.env("", map[string]string{"A": "2"}); !slices.Equal(got, []string{"A=2", "PATH=/app"}) {
		t.Fatalf("env %q", got)
	}
}
