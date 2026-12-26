package quest

import (
	"os"
	"path/filepath"
	"testing"
)

// TestCopySources: a backup has the learner's files, and not what Gradle
// built from them.
func TestCopySources(t *testing.T) {
	src, dst := t.TempDir(), filepath.Join(t.TempDir(), "backup")
	files := map[string]bool{ // path: is it copied?
		"NOTES.md":                          true,
		"job/build.gradle.kts":              true,
		"job/src/main/java/job/Job.java":    true,
		"job/src/main/java/build/Tool.java": true, // a package that is called build
		"job/build/libs/job.jar":            false,
		"job/build/classes/job/Job.class":   false,
	}
	for name := range files {
		path := filepath.Join(src, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(name), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := copySources(src, dst); err != nil {
		t.Fatal(err)
	}
	for name, want := range files {
		if got := exists(filepath.Join(dst, name)); got != want {
			t.Errorf("%s: copied %v, want %v", name, got, want)
		}
	}
}
