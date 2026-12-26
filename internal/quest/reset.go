package quest

import (
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// Reset restores a level's files to the last commit, after copying the
// current files to .quest/backup/ so nothing is lost by accident (what Gradle
// built can be built again, so it stays out). NOTES.md is
// kept unless withNotes is true: predictions are worth keeping even when the
// code is thrown away. Files the learner added are left alone.
func Reset(root string, l *Level, withNotes bool) (backup string, err error) {
	rel, err := filepath.Rel(root, l.dir)
	if err != nil {
		return "", err
	}
	backup = filepath.Join(root, ".quest", "backup", fmt.Sprintf("%s-%s", l.ID, time.Now().Format("20060102-150405.000")))
	if err := copySources(l.dir, backup); err != nil {
		return "", fmt.Errorf("backup: %w", err)
	}

	args := []string{"restore", "--source=HEAD", "--worktree", "--", rel}
	if !withNotes {
		args = append(args, ":(exclude)"+filepath.ToSlash(filepath.Join(rel, l.Notes)))
	}
	cmd := exec.Command("git", args...)
	cmd.Dir = root
	if out, err := cmd.CombinedOutput(); err != nil {
		return backup, fmt.Errorf("git %v: %v\n%s", args, err, out)
	}
	return backup, nil
}

// copySources copies a directory without the build directories of the Gradle
// projects in it.
func copySources(src, dst string) error {
	return filepath.WalkDir(src, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, p)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			if d.Name() == "build" && exists(filepath.Join(filepath.Dir(p), "build.gradle.kts")) {
				return filepath.SkipDir
			}
			return os.MkdirAll(target, 0o755)
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		return os.WriteFile(target, b, 0o644)
	})
}

func exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// FindLevel returns the level with the given ID (e.g. "L2").
func FindLevel(levels []*Level, id string) (*Level, error) {
	for _, l := range levels {
		if strings.EqualFold(l.ID, id) {
			return l, nil
		}
	}
	return nil, fmt.Errorf("no level %q (see `quest status`)", id)
}
