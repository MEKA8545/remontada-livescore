# Team workflow

The five open module issues are the starting allocation. Choose one module each, then the leader assigns the issue before any feature work. The initial shared scaffold is a setup baseline, not a sixth graded module or claimed student implementation. It is AI-assisted and should be reviewed together.

For every actual task create an assigned issue (split a module into smaller issues when useful), branch from current main, implement and test, commit real changes gradually, open a PR named exactly name_#issue_number and write Closes #N in its body. Another member reviews; merge when tests pass. Do not fabricate contributions or commit all work just before delivery.

Example:
```sh
git switch main
git pull
git switch -c feature/3-kafka-ingestion
# implement and test
git add <your-files>
git commit -m "Implement Kafka producer"
git push -u origin feature/3-kafka-ingestion
```

Branch number above is illustrative; use the actual issue number. Keep shared contract edits coordinated. Prefer small genuine PRs over one huge PR; use separately assigned child issues when splitting a module. Never commit credentials, student IDs or private course files.

## Checkpoints
Day 1–2: choose owners and review interfaces, infrastructure first.
Day 3–5: independent implementations and first vertical slice.
Day 6–10: integrate all routes and GUI.
Day 11–14: correctness, performance, demo, documentation; bonus only if core is stable. Confirm official deadline.
