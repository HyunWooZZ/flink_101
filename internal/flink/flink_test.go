package flink

import (
	"context"
	"encoding/json"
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

func TestUserMetric(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /jobs/j/vertices/{v}/subtasks/metrics", func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.PathValue("v") == "a":
			w.Write([]byte(`[{"id":"numRecordsIn"}]`))
		case r.URL.Query().Get("get") == "read_or_set_aside.dead_letters":
			w.Write([]byte(`[{"id":"read_or_set_aside.dead_letters","sum":12.0}]`))
		default:
			w.Write([]byte(`[{"id":"read_or_set_aside.dead_letters"},{"id":"read_or_set_aside.numRecordsIn"}]`))
		}
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	d := Detail{Vertices: []Vertex{{ID: "a"}, {ID: "b"}}}
	if sum, ok, err := New(srv.URL).UserMetric(context.Background(), d, "j", "dead_letters"); sum != 12 || !ok || err != nil {
		t.Errorf("got %v, %v, %v", sum, ok, err)
	}
	if _, ok, err := New(srv.URL).UserMetric(context.Background(), d, "j", "letters"); ok || err != nil {
		t.Errorf("another name: got %v, %v", ok, err)
	}
}

func TestDeleteSavepoint(t *testing.T) {
	polls, failure := 0, ""
	mux := http.NewServeMux()
	mux.HandleFunc("POST /savepoint-disposal", func(w http.ResponseWriter, r *http.Request) {
		var body map[string]string
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body["savepoint-path"] != "s3://flink/savepoints/savepoint-1" {
			t.Errorf("got %v, %v", body, err)
		}
		w.Write([]byte(`{"request-id":"r1"}`))
	})
	mux.HandleFunc("GET /savepoint-disposal/r1", func(w http.ResponseWriter, r *http.Request) {
		if polls++; polls == 1 {
			w.Write([]byte(`{"status":{"id":"IN_PROGRESS"}}`))
			return
		}
		w.Write([]byte(`{"status":{"id":"COMPLETED"},"operation":{` + failure + `}}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	c := New(srv.URL)
	if err := c.DeleteSavepoint(context.Background(), "s3://flink/savepoints/savepoint-1"); err != nil || polls != 2 {
		t.Errorf("%d polls, %v", polls, err)
	}
	failure = `"failure-cause":{"stack-trace":"x\nCaused by: java.io.IOException: no such file"}`
	if err := c.DeleteSavepoint(context.Background(), "s3://flink/savepoints/savepoint-1"); err == nil || err.Error() != "java.io.IOException: no such file" {
		t.Errorf("got %v", err)
	}
}
