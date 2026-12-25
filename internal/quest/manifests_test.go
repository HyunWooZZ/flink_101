package quest

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// TestManifests parses every document of the lab's manifests on its own,
// as kubectl does: a YAML anchor does not reach past "---".
func TestManifests(t *testing.T) {
	files, err := filepath.Glob("../../k8s/*.yaml")
	if err != nil || len(files) == 0 {
		t.Fatalf("no manifests: %v", err)
	}
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for i, doc := range strings.Split(string(b), "\n---\n") {
			var v any
			if err := yaml.Unmarshal([]byte(doc), &v); err != nil {
				t.Errorf("%s, document %d: %v", filepath.Base(f), i+1, err)
			}
		}
	}
}

// TestNoOptionTwice: Flink does not start with a configuration that sets an
// option twice, and the operator's comes from a chart that sets some itself.
func TestNoOptionTwice(t *testing.T) {
	b, err := os.ReadFile("../../k8s/operator.yaml")
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, doc := range strings.Split(string(b), "\n---\n") {
		var cm struct {
			Kind string            `yaml:"kind"`
			Data map[string]string `yaml:"data"`
		}
		if yaml.Unmarshal([]byte(doc), &cm) != nil || cm.Kind != "ConfigMap" {
			continue
		}
		for name, text := range cm.Data {
			if !strings.HasSuffix(name, ".yaml") {
				continue
			}
			found = true
			var v map[string]any
			if err := yaml.Unmarshal([]byte(text), &v); err != nil { // yaml.v3 refuses duplicate keys
				t.Errorf("%s: %v", name, err)
			}
		}
	}
	if !found {
		t.Error("the operator's ConfigMap has no configuration")
	}
}
