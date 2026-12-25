package quest

import (
	"bytes"
	"context"
	"encoding/xml"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// Jobs are Java: Gradle subprojects of the build at the repository root, one
// per directory with a build.gradle.kts. Each builds one jar with everything
// the cluster does not have.

// sqlRunner is the program that runs a learner's SQL script.
const sqlRunner = "java/sqlrunner"

// gradle runs a task of a program: levels/L5-survive-the-crash/job and jar
// are :levels:L5-survive-the-crash:job:jar.
func (r *Runner) gradle(ctx context.Context, program, task string) *exec.Cmd {
	path := ":" + strings.ReplaceAll(program, "/", ":") + ":" + task
	cmd := exec.CommandContext(ctx, filepath.Join(r.Root, "gradlew"), "--quiet", "--console=plain", path)
	cmd.Dir = r.Root
	return cmd
}

// build compiles a program and returns its jar. ok is false when the
// learner's code does not compile.
func (r *Runner) build(ctx context.Context, program string) (jar string, ok bool) {
	program = filepath.ToSlash(filepath.Clean(program))
	r.printf("🔨 Building %s\n", program)
	cmd := r.gradle(ctx, program, "jar")
	cmd.Stdout, cmd.Stderr = r.Out, r.Out
	if err := cmd.Run(); err != nil {
		r.printf("❌ Build failed. Fix the compile errors first.\n")
		return "", false
	}
	name := filepath.Base(program)
	return filepath.Join(r.Root, program, "build", "libs", name+".jar"), true
}

// tests are the results of a program's unit tests.
type tests struct{ passed, failed int }

// test runs the unit tests of the programs that have some. A failure does
// not stop the check: what the job does in the lab is worth seeing as well.
func (r *Runner) test(ctx context.Context, programs ...string) (sum tests, found bool, err error) {
	for _, p := range programs {
		if p == "" {
			continue
		}
		p = filepath.ToSlash(filepath.Clean(p))
		if _, err := os.Stat(filepath.Join(r.Root, p, "src", "test")); err != nil {
			continue
		}
		found = true
		r.printf("🧪 Running the unit tests of %s\n", p)
		// Reports of an earlier build would hide that the tests do not compile.
		reports := filepath.Join(r.Root, p, "build", "test-results", "test")
		if err := os.RemoveAll(reports); err != nil {
			return sum, found, err
		}
		var out bytes.Buffer
		cmd := r.gradle(ctx, p, "test")
		cmd.Stdout, cmd.Stderr = &out, &out
		failure := cmd.Run()
		if ctx.Err() != nil {
			return sum, found, ctx.Err()
		}
		t, names, err := readReports(reports)
		if err != nil {
			return sum, found, err
		}
		if failure != nil && t.failed == 0 {
			r.printf("%s", out.String())
			names, t.failed = []string{"the tests did not run; Gradle says why above"}, 1
		}
		for _, n := range names {
			r.printf("   ❌ %s\n", n)
		}
		r.printf("   %d passed, %d failed\n", t.passed, t.failed)
		sum.passed, sum.failed = sum.passed+t.passed, sum.failed+t.failed
	}
	return sum, found, nil
}

// readReports adds up the JUnit reports in dir, and names the failures.
func readReports(dir string) (t tests, failures []string, err error) {
	paths, err := filepath.Glob(filepath.Join(dir, "TEST-*.xml"))
	if err != nil {
		return t, nil, err
	}
	for _, path := range paths {
		b, err := os.ReadFile(path)
		if err != nil {
			return t, nil, err
		}
		type failure struct {
			Message string `xml:"message,attr"`
		}
		var suite struct {
			Cases []struct {
				Class   string    `xml:"classname,attr"`
				Name    string    `xml:"name,attr"`
				Failure *failure  `xml:"failure"`
				Error   *failure  `xml:"error"`
				Skipped *struct{} `xml:"skipped"`
			} `xml:"testcase"`
		}
		if err := xml.Unmarshal(b, &suite); err != nil {
			return t, nil, fmt.Errorf("%s: %w", path, err)
		}
		for _, c := range suite.Cases {
			f := c.Failure
			if f == nil {
				f = c.Error
			}
			switch {
			case f != nil:
				t.failed++
				why, _, _ := strings.Cut(strings.TrimPrefix(f.Message, "org.opentest4j.AssertionFailedError: "), "\n")
				failures = append(failures, fmt.Sprintf("%s.%s: %.200s", c.Class, strings.TrimSuffix(c.Name, "()"), why))
			case c.Skipped == nil:
				t.passed++
			}
		}
	}
	return t, failures, nil
}
