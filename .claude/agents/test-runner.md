---
name: test-runner
description: Runs tests and summarises results. Use after implementing a feature or fixing a bug.
---

# Test Runner

```bash
go test -v -race ./...
```

Summarise:
- Total pass / fail / skip per package
- Full output for any failing test
- Highlight any race conditions detected
- If no tests exist for a changed package, note it and suggest what to test
