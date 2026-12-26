package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
)

func TestDashboardBundle(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"index.html", "styles.css", "private.txt"} {
		if err := os.WriteFile(dir+"/"+name, []byte(name), 0600); err != nil {
			t.Fatal(err)
		}
	}
	mux := withDashboard(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(401) }), dir)
	for path, want := range map[string]int{"/": 200, "/styles.css": 200, "/private.txt": 401, "/api/v1/cluster": 401, "/src/": 401} {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest("GET", path, nil))
		if rec.Code != want {
			t.Errorf("%s returned %d", path, rec.Code)
		}
	}
}
