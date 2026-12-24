package profiles

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"flink101/internal/truth"
)

func TestService(t *testing.T) {
	s := &Service{}
	srv := httptest.NewServer(s)
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/players/p0000001")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 || !strings.Contains(string(b), truth.Tier("p0000001")) {
		t.Errorf("got %d %s", resp.StatusCode, b)
	}
	s.Set(Behavior{ErrorRatio: 1})
	if resp, err = http.Get(srv.URL + "/players/p0000001"); err != nil || resp.StatusCode != 503 {
		t.Errorf("got %v, %v, want 503", resp, err)
	}
	if s.Calls.Load() != 2 || s.Errors.Load() != 1 {
		t.Errorf("calls %d errors %d", s.Calls.Load(), s.Errors.Load())
	}
}
