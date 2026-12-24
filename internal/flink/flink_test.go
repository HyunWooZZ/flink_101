package flink

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestRootCause(t *testing.T) {
	trace := "org.apache.flink.X: wrapper\n\tat a.b\nCaused by: java.lang.A: first\n\tat c\nCaused by: java.lang.B: the reason\n"
	if got := RootCause(trace); got != "java.lang.B: the reason" {
		t.Errorf("got %q", got)
	}
	if got := RootCause("only line\nsecond"); got != "only line" {
		t.Errorf("got %q", got)
	}
}

func TestDetailRunning(t *testing.T) {
	d := Detail{State: "RUNNING", Vertices: []Vertex{{Parallelism: 2, Tasks: map[string]int{"RUNNING": 1, "INITIALIZING": 1}}}}
	if d.Running() {
		t.Error("a job with an initializing task is not running yet")
	}
	d.Vertices[0].Tasks = map[string]int{"RUNNING": 2}
	if !d.Running() {
		t.Error("every task runs")
	}
}

func TestUploadAndRun(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /jars/upload", func(w http.ResponseWriter, r *http.Request) {
		if _, _, err := r.FormFile("jarfile"); err != nil {
			t.Errorf("no jarfile: %v", err)
		}
		w.Write([]byte(`{"filename":"/tmp/flink-web/abc_job.jar","status":"success"}`))
	})
	mux.HandleFunc("POST /jars/abc_job.jar/run", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		w.Write([]byte(`{"errors":["Bad","x\nCaused by: java.lang.IllegalArgumentException: no topic"]}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	jar := filepath.Join(t.TempDir(), "job.jar")
	if err := os.WriteFile(jar, []byte("PK"), 0o644); err != nil {
		t.Fatal(err)
	}
	c := New(srv.URL)
	id, err := c.Upload(context.Background(), jar)
	if err != nil || id != "abc_job.jar" {
		t.Fatalf("upload: %q, %v", id, err)
	}
	_, err = c.Run(context.Background(), id, Submission{Args: []string{"--output", "x"}})
	if err == nil || err.(*Error).Message != "java.lang.IllegalArgumentException: no topic" {
		t.Errorf("got %v", err)
	}
}
