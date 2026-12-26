package runtime

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"
)

func TestLogIsCapped(t *testing.T) { synctest.Test(t, testLogIsCapped) }

func testLogIsCapped(t *testing.T) {
	start := time.Now()
	path := filepath.Join(t.TempDir(), "log")
	l, err := openLog(path)
	if err != nil {
		t.Fatal(err)
	}
	chunk := bytes.Repeat([]byte("x"), 1<<20)
	for range 23 {
		if n, err := l.Write(chunk); n != len(chunk) || err != nil {
			t.Fatal(n, err)
		}
	}
	if d := time.Since(start); d < 10*time.Second || d > 24*time.Second {
		t.Errorf("23 MiB took %v", d)
	}
	l.Write([]byte("last"))
	l.Close()
	now, _ := os.ReadFile(path)
	old, _ := os.ReadFile(path + ".old")
	if len(now) > maxLog || len(old) > maxLog || len(old) < maxLog/2 || !bytes.HasSuffix(now, []byte("last")) {
		t.Errorf("%d and %d bytes", len(now), len(old))
	}
	// Even without a usable file, the application must be able to go on.
	if n, err := l.Write([]byte("more")); n != 4 || err != nil {
		t.Error(n, err)
	}
}
