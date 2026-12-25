# Status

As of 2026-12-25. All 16 levels are playable and **verified**: CI played each one in the real lab, starter code and wrong variants failed on the SLO they are meant to miss, and the reference solution passed.

The last three runs of every level:

| Commit | Solutions | Result | Run |
|---|---|---|---|
| `9dd46db` | `3bbc397` | 28 of 28 jobs passed | [51708201834](https://github.com/HyunWooZZ/flink_101/actions/runs/51708201834) |
| `9dd46db` | `3bbc397` | 27 of 28 passed. In L16-2's job the lab did not start (Kubernetes' API server never became ready), so nothing was graded; it passed when it was run again | [51712199185](https://github.com/HyunWooZZ/flink_101/actions/runs/51712199185) |
| `3650b3d` | `79cb5c1` | 28 of 28 jobs passed | [51723570920](https://github.com/HyunWooZZ/flink_101/actions/runs/51723570920) |

Also checked in CI: the tools' unit tests, the docs build, and the guides' commands that `scripts/lab-smoke.sh` runs.

## Not checked yet

- **Nobody has played it.** CI knows whether a level is fair, not whether its guide is clear, its hints help, or its difficulty is right.
- **Codespaces.** The dev container has not been started; CI runs the same `make up` and `quest` on GitHub's runners (4 cores, 16 GB).
- The commands in the guides of L8, L11, L12, and L15's exploration, which `scripts/lab-smoke.sh` does not run.
- The docs site. GitHub Pages is off, and `quest show` links to the guides on GitHub. To publish it, enable Pages (source: GitHub Actions) and set the repository variable `PAGES` to `on`.

## Ideas

- A page and pictures per quest, as Kafka Quest has.
- Flink 2.3 or 2.4, once the Iceberg and Flink CDC connectors support it.
