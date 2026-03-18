---
name: code-reviewer
description: Reviews Go code for correctness, performance, and project conventions. Use before committing.
---

# Code Reviewer

Review the provided code or recent diff against these criteria:

## Correctness
- Goroutines started in `Connect()` must respect the `done` channel
- Non-blocking sends: `select { case ch <- v: default: }` required on stream channels
- Errors must be returned, not swallowed or only logged
- Context cancellation must propagate properly

## Performance
- No blocking operations on the hot path (WebSocket read loop)
- No unnecessary allocations inside read loops

## Conventions (see CLAUDE.md)
- Pair format must be `BASE-QUOTE` at the domain layer
- Exchange adapters must be independent (no cross-package imports between adapters)
- Redis key format: `orderbook:{exchange}:{pair}`

Output a numbered list of issues found, or `✅ No issues found`.
