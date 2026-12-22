//go:build leandiff

package health

import (
	"bufio"
	"fmt"
	"net/http/httptest"
	"os"
	"testing"
)

func TestLeanHealth(t *testing.T) {
	f, err := os.Open(os.Getenv("HITCH_HEALTH_CASES"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	rows := bufio.NewScanner(f)
	n := 0
	for rows.Scan() {
		var verb, path string
		var active, drain, passed bool
		var want int
		if _, err := fmt.Sscan(rows.Text(), &verb, &path, &active, &drain, &passed, &want); err != nil {
			t.Fatal(err)
		}
		// A Store has no remote dependency check.
		if !passed {
			continue
		}
		s := New(Config{Active: func() bool { return active }})
		if drain {
			s.Drain()
		}
		w := httptest.NewRecorder()
		s.ServeHTTP(w, httptest.NewRequest(verb, path, nil))
		if w.Code != want || w.Body.Len() != 0 || w.Header().Get("Cache-Control") != "no-store" || (want == 405 && w.Header().Get("Allow") != "GET, HEAD") {
			t.Fatalf("%s: got %d %v body=%q", rows.Text(), w.Code, w.Header(), w.Body.String())
		}
		n++
	}
	if rows.Err() != nil || n != 60 {
		t.Fatalf("read %d cases: %v", n, rows.Err())
	}
}
