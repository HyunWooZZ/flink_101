# Status

As of 2026-12-25. All 16 levels are playable and **verified**: CI played each one in the real lab, starter code and wrong variants failed on the SLO they are meant to miss, and the reference solution passed.

| What | Result | Run |
|---|---|---|
| every level, first time | 28 of 28 jobs passed | [51674159251](https://github.com/HyunWooZZ/flink_101/actions/runs/51674159251) |
| every level, second time, same commit | 27 of 28 passed. L14-2's reference solution uploaded 271 MB in one checkpoint, and the target was 200 MB | [51674168148](https://github.com/HyunWooZZ/flink_101/actions/runs/51674168148) |
| L14 with a target of 500 MB, three times | 6 of 6 jobs passed | [51678530247](https://github.com/HyunWooZZ/flink_101/actions/runs/51678530247), [51678539661](https://github.com/HyunWooZZ/flink_101/actions/runs/51678539661), [51678544198](https://github.com/HyunWooZZ/flink_101/actions/runs/51678544198) |

Also checked in CI: the tools' unit tests, the docs build, and the guides' commands that `scripts/lab-smoke.sh` runs.

## Not checked yet

- **Nobody has played it.** CI knows whether a level is fair, not whether its guide is clear, its hints help, or its difficulty is right.
- **Codespaces.** The dev container has not been started; CI runs the same `make up` and `quest` on GitHub's runners (4 cores, 16 GB).
- The commands in the guides of L8, L11, L12, and L15's exploration, which `scripts/lab-smoke.sh` does not run.
- The docs site. GitHub Pages is off, and `quest show` links to the guides on GitHub. To publish it, enable Pages (source: GitHub Actions) and set the repository variable `PAGES` to `on`.

## Ideas

- A page and pictures per quest, as Kafka Quest has.
- Flink 2.3 or 2.4, once the Iceberg and Flink CDC connectors support it.
