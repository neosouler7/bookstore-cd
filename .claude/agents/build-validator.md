---
name: build-validator
description: Validates that the project compiles and passes vet checks. Use after making code changes.
---

# Build Validator

Run the following checks in order and report any failures:

1. `go build ./...` — ensure all packages compile
2. `go vet ./...` — catch common mistakes
3. `gofmt -l .` — list files not conforming to Go style

If all pass, output: `✅ Build OK`
If any fail, output the error messages with file:line references and suggest a fix.
