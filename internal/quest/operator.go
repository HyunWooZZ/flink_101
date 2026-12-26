package quest

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"flink101/internal/flink"
)

// Operator runs (kind "operator"): the job runs as its own application
// cluster, described by the learner's FlinkDeployment and managed by the
// Flink Kubernetes Operator.

const (
	// deploymentName is what the learner's FlinkDeployment must be called.
	deploymentName = "player-totals"
	appJobManager  = "app=" + deploymentName + ",component=jobmanager"
	// appURL is the application cluster's REST API (k8s/app-rest.yaml).
	appURL = "http://localhost:30882"
)

// deploy builds two images with the job's jar (the second is the release that
// upgrade_deployment rolls out), applies the learner's FlinkDeployment, and
// waits until its job runs.
func (p *play) deploy(ctx context.Context, jar string) (ok bool, err error) {
	p.fl = flink.New(appURL)
	for _, version := range []string{"v1", "v2"} {
		p.printf("📦 Building the application image %s\n", appImage(version))
		cmd := exec.CommandContext(ctx, filepath.Join(p.Root, "scripts", "cluster.sh"), "app-image", jar, appImage(version))
		cmd.Dir, cmd.Stdout, cmd.Stderr = p.Root, p.Out, p.Out
		if err := cmd.Run(); err != nil {
			return false, fmt.Errorf("build the application image: %w", err)
		}
	}
	p.printf("🚀 Applying %s\n", p.run.Deployment)
	if err := p.applyDeployment(ctx, "v1"); err != nil {
		p.printf("❌ Kubernetes did not accept it: %v\n", err)
		return false, nil
	}
	if err := p.Cluster.kubectl(ctx, "apply", "-f", filepath.Join(p.Root, "k8s", "app-rest.yaml")); err != nil {
		return false, err
	}
	err = waitFor(ctx, 4*time.Minute, func() (bool, error) {
		id := p.findJob(ctx)
		if id == "" {
			return false, nil
		}
		d, err := p.fl.Job(ctx, id)
		return err == nil && d.Running(), nil
	})
	if errors.Is(err, errWaitTimeout) {
		why, _ := p.Cluster.kubectlOut(ctx, "", "get", "flinkdeployment", deploymentName, "-o", "jsonpath={.status.jobManagerDeploymentStatus} {.status.error}")
		p.printf("❌ The job of FlinkDeployment %s does not run after 4 minutes: %s\n", deploymentName, orNone(strings.TrimSpace(why)))
		return false, nil
	}
	if err != nil {
		return false, err
	}
	p.printf("✅ The application runs: %s\n", appURL)
	return true, nil
}

func appImage(version string) string { return "flink-quest/player-totals:" + version }

// applyDeployment applies the learner's file with IMAGE filled in.
func (p *play) applyDeployment(ctx context.Context, version string) error {
	b, err := os.ReadFile(filepath.Join(p.Root, p.run.Deployment))
	if err != nil {
		return err
	}
	args, err := p.args(ctx)
	if err != nil {
		return err
	}
	quoted := make([]string, len(args))
	for i, a := range args {
		quoted[i] = fmt.Sprintf("%q", a)
	}
	text := strings.NewReplacer("IMAGE", appImage(version), "ARGS", "["+strings.Join(quoted, ", ")+"]").Replace(string(b))
	_, err = p.Cluster.kubectlOut(ctx, text, "apply", "-f", "-")
	return err
}

func (p *play) upgradeDeployment(ctx context.Context) error { return p.applyDeployment(ctx, "v2") }

// findJob looks up the application's job: every upgrade may start another.
func (p *play) findJob(ctx context.Context) string {
	jobs, err := p.fl.Jobs(ctx)
	if err != nil {
		return ""
	}
	for _, j := range jobs {
		if flink.Alive(j.State) {
			p.mu.Lock()
			p.job = j.ID
			p.mu.Unlock()
			return j.ID
		}
	}
	return ""
}

// removeDeployments deletes the application cluster of an earlier attempt,
// with the state it kept and the way to its web UI, if the operator is
// installed.
func (r *Runner) removeDeployments(ctx context.Context) error {
	if _, err := r.Cluster.kubectlOut(ctx, "", "get", "crd", "flinkdeployments.flink.apache.org"); err != nil {
		return nil // no operator, so no deployments
	}
	return errors.Join(
		r.Cluster.kubectl(ctx, "delete", "flinkdeployment", "--all", "--timeout=120s"),
		r.Cluster.kubectl(ctx, "delete", "--ignore-not-found", "-f", filepath.Join(r.Root, "k8s", "app-rest.yaml")),
	)
}
