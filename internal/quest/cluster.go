package quest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Cluster controls the lab in k3s: Flink, and the one Kafka broker its jobs
// read from and write to.
type Cluster struct {
	Brokers   []string // as this machine reaches them
	Internal  string   // as jobs reach them, inside the cluster
	Namespace string
}

// Components are the optional parts of the lab that `scripts/cluster.sh
// start` knows. Levels list the ones they use under `needs:`.
var Components = []string{"operator", "lakehouse", "adaptive"}

func (c *Cluster) kubectl(ctx context.Context, args ...string) error {
	_, err := c.kubectlOut(ctx, "", args...)
	return err
}

// kubectlOut runs kubectl with stdin and returns what it prints.
func (c *Cluster) kubectlOut(ctx context.Context, stdin string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "kubectl", append([]string{"-n", c.Namespace}, args...)...)
	if stdin != "" {
		cmd.Stdin = strings.NewReader(stdin)
	}
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("kubectl %s: %v\n%s", strings.Join(args, " "), err, stderr.String())
	}
	return strings.TrimSpace(string(out)), nil
}

func (c *Cluster) admin() (*kadm.Client, func(), error) {
	cl, err := kgo.NewClient(kgo.SeedBrokers(c.Brokers...))
	if err != nil {
		return nil, nil, err
	}
	return kadm.NewClient(cl), cl.Close, nil
}

// ResetTopic deletes the topic if it exists and creates it fresh.
func (c *Cluster) ResetTopic(ctx context.Context, t TopicSpec) error {
	adm, done, err := c.admin()
	if err != nil {
		return err
	}
	defer done()
	if _, err := adm.DeleteTopics(ctx, t.Name); err != nil {
		return err
	}
	configs := map[string]*string{}
	for k, v := range t.Configs {
		configs[k] = &v
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		resp, err := adm.CreateTopic(ctx, t.Partitions, 1, configs, t.Name)
		if err == nil {
			err = resp.Err
		}
		// Deletion is asynchronous; retry until the old topic is gone.
		if errors.Is(err, kerr.TopicAlreadyExists) && time.Now().Before(deadline) {
			time.Sleep(300 * time.Millisecond)
			continue
		}
		if err != nil {
			return fmt.Errorf("create topic %s: %w", t.Name, err)
		}
		// For a moment the broker can still answer with the topic that was
		// just deleted. A client that reads that one sees the results of the
		// run before, and never those of this one.
		return c.waitTopic(ctx, adm, t.Name, deadline, func(d kadm.TopicDetail) bool { return d.ID == resp.ID })
	}
}

// GrowTopic adds partitions to a topic until it has n.
func (c *Cluster) GrowTopic(ctx context.Context, topic string, n int) error {
	adm, done, err := c.admin()
	if err != nil {
		return err
	}
	defer done()
	resp, err := adm.UpdatePartitions(ctx, n, topic)
	if err != nil {
		return err
	}
	if err := resp.Error(); err != nil {
		return err
	}
	return c.waitTopic(ctx, adm, topic, time.Now().Add(30*time.Second), func(d kadm.TopicDetail) bool { return len(d.Partitions) == n })
}

// waitTopic waits until the broker knows the topic as it should be, with a
// leader for each partition.
func (c *Cluster) waitTopic(ctx context.Context, adm *kadm.Client, topic string, deadline time.Time, right func(kadm.TopicDetail) bool) error {
	for {
		md, err := adm.Metadata(ctx, topic)
		if err == nil && usable(md.Topics[topic]) && right(md.Topics[topic]) {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("topic %s is not ready: %v", topic, err)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// usable reports whether every partition of a topic has a leader.
func usable(d kadm.TopicDetail) bool {
	for _, p := range d.Partitions {
		if p.Err != nil || p.Leader < 0 {
			return false
		}
	}
	return len(d.Partitions) > 0
}

// NodeIP is the address pods reach this machine at.
func (c *Cluster) NodeIP(ctx context.Context) (string, error) {
	return c.kubectlOut(ctx, "", "get", "node", "-o",
		`jsonpath={.items[0].status.addresses[?(@.type=="InternalIP")].address}`)
}

// KillPod crashes a pod that matches selector: it gets no time to shut down,
// and Kubernetes starts a new one.
func (c *Cluster) KillPod(ctx context.Context, selector string) (string, error) {
	out, err := c.kubectlOut(ctx, "", "get", "pods", "-l", selector, "--field-selector=status.phase=Running", "-o", "name")
	if err != nil {
		return "", err
	}
	pods := strings.Fields(out)
	if len(pods) == 0 {
		return "", fmt.Errorf("no running pod matches %s", selector)
	}
	return pods[0], c.crash(ctx, pods[0])
}

func (c *Cluster) crash(ctx context.Context, pod string) error {
	return c.kubectl(ctx, "delete", "--grace-period=0", "--force", "--wait=false", "pod/"+strings.TrimPrefix(pod, "pod/"))
}

// podAt returns the name of the running pod with the given IP.
func (c *Cluster) podAt(ctx context.Context, ip string) (string, error) {
	out, err := c.kubectlOut(ctx, "", "get", "pods", "-o", `jsonpath={range .items[*]}{.status.podIP} {.metadata.name}{"\n"}{end}`)
	if err != nil {
		return "", err
	}
	for _, line := range strings.Split(out, "\n") {
		if at, name, ok := strings.Cut(line, " "); ok && at == ip {
			return name, nil
		}
	}
	return "", fmt.Errorf("no pod has the address %q", ip)
}

const (
	jobManager = "app=flink,component=jobmanager"
	// defaultTaskManagers is how many the session cluster has when no run
	// says otherwise (k8s/flink.yaml).
	defaultTaskManagers = 2
)

// ScaleTaskManagers sets how many TaskManagers the session cluster has.
func (c *Cluster) ScaleTaskManagers(ctx context.Context, n int) error {
	return c.kubectl(ctx, "scale", "deployment/flink-taskmanager", fmt.Sprintf("--replicas=%d", n))
}

// topicWriter writes quest's own records (rules, profiles) to a topic.
func (c *Cluster) write(ctx context.Context, topic string, rows map[string]any) error {
	cl, err := kgo.NewClient(kgo.SeedBrokers(c.Brokers...), kgo.DefaultProduceTopic(topic))
	if err != nil {
		return err
	}
	defer cl.Close()
	recs := make([]*kgo.Record, 0, len(rows))
	for k, v := range rows {
		b, err := json.Marshal(v)
		if err != nil {
			return err
		}
		recs = append(recs, &kgo.Record{Key: []byte(k), Value: b})
	}
	return cl.ProduceSync(ctx, recs...).FirstErr()
}
