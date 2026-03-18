# Lint & Format

Run static analysis and fix formatting.

```bash
go vet ./...
gofmt -l .
gofmt -w .
```

List any `go vet` warnings and files that were reformatted.
