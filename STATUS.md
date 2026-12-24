# Status

As of 2026-12-25. All 16 levels are drafted. "Verified" means that CI played the level in the real lab: starter code and wrong variants failed on the SLO they are meant to miss, and the reference solution passed. Run: [51628570415](https://github.com/HyunWooZZ/flink_101/actions/runs/51628570415).

| Level | State | What is open |
|---|---|---|
| L1, L3, L4, L6, L7, L8, L13, L16 | verified | |
| L2 | partly | L2-4 is verified. The L2-2 job failed in this run and passed in the one before ([51626364080](https://github.com/HyunWooZZ/flink_101/actions/runs/51626364080)); cause not looked at |
| L5 | partly | L5-2 is verified. In L5-4 the reference solution passes, but so does the wrong variant `slow` (checkpoint every 20 s): the quest is too easy |
| L14 | partly | L14-4 is verified. The L14-2 job failed; cause not looked at |
| L9, L10, L15 | failing | cause not looked at |
| L11 | failing | L11-2: Flink refuses every variant, the reference solution too: `CalciteException: Non-query expression encountered in illegal context`. L11-4 failed as well; its log was not looked at |
| L12 | failing | `scripts/cluster.sh start operator` exits with 1, so no quest was played |

Also checked in CI: the tools' unit tests, the docs build, and the guides' commands that `scripts/lab-smoke.sh` runs (not those of L8, L11, and L12).

Not done: the docs site (GitHub Pages is off; set the repository variable `PAGES` to `on` after enabling it), and a run by a person in a Codespace.

To see a failure: open the run above, or play the level again with `gh workflow run levels.yml -f levels=L9`.
