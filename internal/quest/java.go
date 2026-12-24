package quest

import (
	"context"
	"os/exec"
	"path/filepath"
	"strings"
)

// Jobs are Java: Gradle subprojects of the build at the repository root, one
// per directory with a build.gradle.kts. Each builds one jar with everything
// the cluster does not have.

// sqlRunner is the program that runs a learner's SQL script.
const sqlRunner = "java/sqlrunner"

// build compiles a program and returns its jar. ok is false when the
// learner's code does not compile.
func (r *Runner) build(ctx context.Context, program string) (jar string, ok bool) {
	program = filepath.ToSlash(filepath.Clean(program))
	r.printf("🔨 Building %s\n", program)
	// levels/L5-survive-the-crash/job -> :levels:L5-survive-the-crash:job
	task := ":" + strings.ReplaceAll(program, "/", ":") + ":jar"
	cmd := exec.CommandContext(ctx, filepath.Join(r.Root, "gradlew"), "--quiet", "--console=plain", task)
	cmd.Dir, cmd.Stdout, cmd.Stderr = r.Root, r.Out, r.Out
	if err := cmd.Run(); err != nil {
		r.printf("❌ Build failed. Fix the compile errors first.\n")
		return "", false
	}
	name := filepath.Base(program)
	return filepath.Join(r.Root, program, "build", "libs", name+".jar"), true
}
