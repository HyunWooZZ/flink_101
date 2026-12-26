// Package flink is quest's side of the lab's Flink cluster: its REST API
// (k8s/flink.yaml).
package flink

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// URL is the session cluster's REST API and web UI, through its NodePort.
const URL = "http://localhost:30881"

// Client talks to one Flink cluster.
type Client struct {
	Base string
}

// New returns a client for the cluster at base (URL for the session cluster).
func New(base string) *Client { return &Client{Base: base} }

var httpClient = &http.Client{Timeout: 60 * time.Second}

func (c *Client) call(ctx context.Context, method, path string, body, out any) error {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.Base+path, rd)
	if err != nil {
		return err
	}
	req.Header.Set("content-type", "application/json")
	return do(req, out)
}

func do(req *http.Request, out any) error {
	resp, err := httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode >= 300 {
		return &Error{Status: resp.StatusCode, Path: req.URL.Path, Message: errorMessage(b)}
	}
	if out == nil || len(b) == 0 {
		return nil
	}
	return json.Unmarshal(b, out)
}

// Error is an answer of the REST API other than success.
type Error struct {
	Status  int
	Path    string
	Message string
}

func (e *Error) Error() string {
	return fmt.Sprintf("%s (HTTP %d from %s)", e.Message, e.Status, e.Path)
}

// errorMessage picks the most useful line out of Flink's error body.
func errorMessage(b []byte) string {
	var e struct {
		Errors []string `json:"errors"`
	}
	if json.Unmarshal(b, &e) != nil || len(e.Errors) == 0 {
		return strings.TrimSpace(string(b))
	}
	return RootCause(strings.Join(e.Errors, "\n"))
}

// RootCause returns the last "Caused by:" message of a Java stack trace, or
// its first line.
func RootCause(trace string) string {
	cause := ""
	for _, line := range strings.Split(trace, "\n") {
		if c, ok := strings.CutPrefix(strings.TrimSpace(line), "Caused by: "); ok {
			cause = c
		}
	}
	if cause == "" {
		cause, _, _ = strings.Cut(strings.TrimSpace(trace), "\n")
	}
	return cause
}

// Job is one entry of the JobManager's job list.
type Job struct {
	ID    string `json:"jid"`
	Name  string `json:"name"`
	State string `json:"state"`
}

// Alive reports whether a job in this state still runs, or is about to.
func Alive(state string) bool {
	switch state {
	case "FINISHED", "CANCELED", "FAILED", "SUSPENDED":
		return false
	}
	return true
}

// Jobs lists every job the cluster knows.
func (c *Client) Jobs(ctx context.Context) ([]Job, error) {
	var out struct {
		Jobs []Job `json:"jobs"`
	}
	err := c.call(ctx, http.MethodGet, "/jobs/overview", nil, &out)
	return out.Jobs, err
}

// Overview is the cluster's size.
type Overview struct {
	TaskManagers int `json:"taskmanagers"`
	Slots        int `json:"slots-total"`
	FreeSlots    int `json:"slots-available"`
}

// Overview returns how many TaskManagers and slots are registered.
func (c *Client) Overview(ctx context.Context) (Overview, error) {
	var out Overview
	err := c.call(ctx, http.MethodGet, "/overview", nil, &out)
	return out, err
}

// TaskManager is one worker of the cluster.
type TaskManager struct {
	ID        string `json:"id"`
	Path      string `json:"path"` // pekko.tcp://flink@10.42.0.12:6122/user/rpc/taskmanager_0
	Slots     int    `json:"slotsNumber"`
	FreeSlots int    `json:"freeSlots"`
}

// Host is the address the TaskManager registered with: its pod's IP.
func (t TaskManager) Host() string {
	_, rest, _ := strings.Cut(t.Path, "@")
	host, _, _ := strings.Cut(rest, ":")
	return host
}

// TaskManagers lists the workers, the busiest first.
func (c *Client) TaskManagers(ctx context.Context) ([]TaskManager, error) {
	var out struct {
		TaskManagers []TaskManager `json:"taskmanagers"`
	}
	err := c.call(ctx, http.MethodGet, "/taskmanagers", nil, &out)
	slices.SortStableFunc(out.TaskManagers, func(a, b TaskManager) int {
		return (b.Slots - b.FreeSlots) - (a.Slots - a.FreeSlots)
	})
	return out.TaskManagers, err
}

// Vertex is one box of the job graph.
type Vertex struct {
	ID          string         `json:"id"`
	Name        string         `json:"name"`
	Parallelism int            `json:"parallelism"`
	Status      string         `json:"status"`
	Tasks       map[string]int `json:"tasks"`
}

// Detail is a job's state and graph.
type Detail struct {
	State string `json:"state"`
	// StartTime is when this JobManager took the job over: another one after
	// a JobManager crash, although the job keeps its ID.
	StartTime int64    `json:"start-time"`
	Vertices  []Vertex `json:"vertices"`
}

// Running reports whether every task of the job runs.
func (d Detail) Running() bool {
	if d.State != "RUNNING" || len(d.Vertices) == 0 {
		return false
	}
	for _, v := range d.Vertices {
		if v.Tasks["RUNNING"]+v.Tasks["FINISHED"] < v.Parallelism {
			return false
		}
	}
	return true
}

// Job returns one job's state and graph.
func (c *Client) Job(ctx context.Context, id string) (Detail, error) {
	var out Detail
	err := c.call(ctx, http.MethodGet, "/jobs/"+id, nil, &out)
	return out, err
}

// Failure returns the root cause of the job's latest failure, or "".
func (c *Client) Failure(ctx context.Context, id string) string {
	var out struct {
		Root    string `json:"root-exception"`
		History struct {
			Entries []struct {
				Stacktrace string `json:"stacktrace"`
			} `json:"entries"`
		} `json:"exceptionHistory"`
	}
	if err := c.call(ctx, http.MethodGet, "/jobs/"+id+"/exceptions", nil, &out); err != nil {
		return ""
	}
	if out.Root == "" && len(out.History.Entries) > 0 {
		out.Root = out.History.Entries[0].Stacktrace
	}
	return RootCause(out.Root)
}

// Upload puts a jar on the cluster and returns its ID.
func (c *Client) Upload(ctx context.Context, jar string) (string, error) {
	f, err := os.Open(jar)
	if err != nil {
		return "", err
	}
	defer f.Close()
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	h := textproto.MIMEHeader{}
	h.Set("Content-Disposition", fmt.Sprintf(`form-data; name="jarfile"; filename=%q`, filepath.Base(jar)))
	h.Set("Content-Type", "application/x-java-archive")
	part, err := mw.CreatePart(h)
	if err != nil {
		return "", err
	}
	if _, err := io.Copy(part, f); err != nil {
		return "", err
	}
	if err := mw.Close(); err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.Base+"/jars/upload", &body)
	if err != nil {
		return "", err
	}
	req.Header.Set("content-type", mw.FormDataContentType())
	var out struct {
		Filename string `json:"filename"`
	}
	if err := do(req, &out); err != nil {
		return "", err
	}
	return filepath.Base(out.Filename), nil
}

// Submission is how to start a job from an uploaded jar.
type Submission struct {
	Args        []string
	Parallelism int
	Savepoint   string
	Config      map[string]string
}

// Run starts the jar's main class and returns the job's ID.
func (c *Client) Run(ctx context.Context, jarID string, s Submission) (string, error) {
	body := map[string]any{"programArgsList": s.Args}
	if s.Parallelism > 0 {
		body["parallelism"] = s.Parallelism
	}
	if s.Savepoint != "" {
		body["savepointPath"] = s.Savepoint
	}
	if len(s.Config) > 0 {
		body["flinkConfiguration"] = s.Config
	}
	var out struct {
		JobID string `json:"jobid"`
	}
	err := c.call(ctx, http.MethodPost, "/jars/"+jarID+"/run", body, &out)
	return out.JobID, err
}

// DeleteJars removes every uploaded jar.
func (c *Client) DeleteJars(ctx context.Context) error {
	var out struct {
		Files []struct {
			ID string `json:"id"`
		} `json:"files"`
	}
	if err := c.call(ctx, http.MethodGet, "/jars", nil, &out); err != nil {
		return err
	}
	for _, f := range out.Files {
		if err := c.call(ctx, http.MethodDelete, "/jars/"+f.ID, nil, nil); err != nil {
			return err
		}
	}
	return nil
}

// Cancel cancels a job.
func (c *Client) Cancel(ctx context.Context, id string) error {
	return c.call(ctx, http.MethodPatch, "/jobs/"+id+"?mode=cancel", nil, nil)
}

// CancelAll cancels every running job and waits until none runs.
func (c *Client) CancelAll(ctx context.Context) error {
	deadline := time.Now().Add(2 * time.Minute)
	for {
		jobs, err := c.Jobs(ctx)
		if err == nil {
			alive := 0
			for _, j := range jobs {
				if !Alive(j.State) {
					continue
				}
				alive++
				if j.State != "CANCELLING" {
					// A job that just ended answers 404 or 409; look again.
					_ = c.Cancel(ctx, j.ID)
				}
			}
			if alive == 0 {
				return nil
			}
			err = fmt.Errorf("%d jobs are still running", alive)
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("cancel Flink jobs: %w", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

// StopWithSavepoint takes a savepoint, stops the job, and returns the
// savepoint's path.
func (c *Client) StopWithSavepoint(ctx context.Context, id string) (string, error) {
	var trigger struct {
		ID string `json:"request-id"`
	}
	if err := c.call(ctx, http.MethodPost, "/jobs/"+id+"/stop", map[string]any{"drain": false}, &trigger); err != nil {
		return "", err
	}
	return c.await(ctx, "/jobs/"+id+"/savepoints/"+trigger.ID)
}

// DeleteSavepoint deletes a savepoint: Flink keeps it until somebody does.
func (c *Client) DeleteSavepoint(ctx context.Context, savepoint string) error {
	var trigger struct {
		ID string `json:"request-id"`
	}
	if err := c.call(ctx, http.MethodPost, "/savepoint-disposal", map[string]string{"savepoint-path": savepoint}, &trigger); err != nil {
		return err
	}
	_, err := c.await(ctx, "/savepoint-disposal/"+trigger.ID)
	return err
}

// await polls an operation that Flink does in the background until it is
// done, and returns its location, if it has one.
func (c *Client) await(ctx context.Context, path string) (location string, err error) {
	for {
		var st struct {
			Status struct {
				ID string `json:"id"`
			} `json:"status"`
			Operation struct {
				Location string `json:"location"`
				Failure  *struct {
					StackTrace string `json:"stack-trace"`
				} `json:"failure-cause"`
			} `json:"operation"`
		}
		if err := c.call(ctx, http.MethodGet, path, nil, &st); err != nil {
			return "", err
		}
		if st.Status.ID == "COMPLETED" {
			if f := st.Operation.Failure; f != nil {
				return "", errors.New(RootCause(f.StackTrace))
			}
			return st.Operation.Location, nil
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(300 * time.Millisecond):
		}
	}
}

// Checkpoints is what the JobManager remembers about a job's checkpoints.
type Checkpoints struct {
	Counts struct {
		Completed int `json:"completed"`
		Failed    int `json:"failed"`
		Restored  int `json:"restored"`
	} `json:"counts"`
	History []Checkpoint `json:"history"`
}

// Checkpoint is one checkpoint of the history. Size is what it uploaded,
// StateSize the whole state it stands for; an incremental checkpoint
// uploads less.
type Checkpoint struct {
	ID          int64  `json:"id"`
	Status      string `json:"status"`
	IsSavepoint bool   `json:"is_savepoint"`
	StateSize   int64  `json:"state_size"`
	Size        int64  `json:"checkpointed_size"`
	DurationMs  int64  `json:"end_to_end_duration"`
}

// Checkpoints returns the job's checkpoint counts and history.
func (c *Client) Checkpoints(ctx context.Context, id string) (Checkpoints, error) {
	var out Checkpoints
	err := c.call(ctx, http.MethodGet, "/jobs/"+id+"/checkpoints", nil, &out)
	return out, err
}

// UserMetric adds up a metric that the job's own code registered as name, over
// all tasks. ok is false while no operator reports it. An operator's metric is
// called <operator>.<name>, or <operator>.<groups>.<name>.
func (c *Client) UserMetric(ctx context.Context, d Detail, id, name string) (sum float64, ok bool, err error) {
	for _, v := range d.Vertices {
		path := "/jobs/" + id + "/vertices/" + v.ID + "/subtasks/metrics"
		var known []struct {
			ID string `json:"id"`
		}
		if err := c.call(ctx, http.MethodGet, path, nil, &known); err != nil {
			return sum, ok, err
		}
		for _, m := range known {
			if !strings.HasSuffix(m.ID, "."+name) {
				continue
			}
			var got []struct {
				Sum float64 `json:"sum"`
			}
			if err := c.call(ctx, http.MethodGet, path+"?agg=sum&get="+url.QueryEscape(m.ID), nil, &got); err != nil {
				return sum, ok, err
			}
			for _, g := range got {
				sum, ok = sum+g.Sum, true
			}
		}
	}
	return sum, ok, nil
}

// Restarts returns the job's numRestarts metric, 0 while it has none.
func (c *Client) Restarts(ctx context.Context, id string) (int, error) {
	var out []struct {
		Value string `json:"value"`
	}
	if err := c.call(ctx, http.MethodGet, "/jobs/"+id+"/metrics?get=numRestarts", nil, &out); err != nil {
		return 0, err
	}
	n := 0
	if len(out) > 0 {
		fmt.Sscan(out[0].Value, &n)
	}
	return n, nil
}
