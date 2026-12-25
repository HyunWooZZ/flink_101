# Status

As of 2026-12-25. All 16 levels are playable and **verified**: CI played each one in the real lab, starter code and wrong variants failed on the SLO they are meant to miss, and the reference solution passed.

The runs after the bosses got new demands and L7-6, L8-6, and L16-5 were added:

| What | Commit | Result | Run |
|---|---|---|---|
| every level but L11 | `0e29c5f` | 30 of 31 jobs passed. In L13-4's job the lab did not start, so nothing was graded | [51726688093](https://github.com/HyunWooZZ/flink_101/actions/runs/51726688093) |
| L13-4 again, with a lab that tries again when the API server restarts | `e215995` | passed | [51727462991](https://github.com/HyunWooZZ/flink_101/actions/runs/51727462991) |
| L11 | `26e9c01` | passed | [51727404571](https://github.com/HyunWooZZ/flink_101/actions/runs/51727404571) |

Also checked in CI: the tools' unit tests, the docs build, and the guides' commands that `scripts/lab-smoke.sh` runs.

## Known problems

- **L11-4 can fail a right job, rarely.** In one of about 20 plays, a player who was deleted in the first second of the copy stayed in the Iceberg table. 18 plays in a row of the reference solution were right after that ([1](https://github.com/HyunWooZZ/flink_101/actions/runs/51724618615), [2](https://github.com/HyunWooZZ/flink_101/actions/runs/51724621848), [3](https://github.com/HyunWooZZ/flink_101/actions/runs/51724625009)). The cause is not known; it looks like Flink CDC's snapshot and not like the job.

## Not checked yet

- **Nobody has played it.** CI knows whether a level is fair, not whether its guide is clear, its hints help, or its difficulty is right.
- **Codespaces.** The dev container has not been started; CI runs the same `make up` and `quest` on GitHub's runners (4 cores, 16 GB).
- The commands in the guides of L8, L11, L12, and L15's exploration, which `scripts/lab-smoke.sh` does not run.
- The docs site. GitHub Pages is off, and `quest show` links to the guides on GitHub. To publish it, enable Pages (source: GitHub Actions) and set the repository variable `PAGES` to `on`.

## Ideas

- A page and pictures per quest, as Kafka Quest has.
- Flink 2.3 or 2.4, once the Iceberg and Flink CDC connectors support it.
