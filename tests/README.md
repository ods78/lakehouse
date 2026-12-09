# Tests

Tests are grouped by how much of the running stack they require.

| Directory | Scope | Requires live services | Entry point |
|---|---|---|---|
| `functional/` | End-to-end functional checks across every layer (containers, CDC, storage, processing, serving, consumers, ops) | Yes | `python3 tests/functional/test_stack.py` |
| `integration/` | Artifact and contract checks for a completed stage (no live service calls) | No | `python3 -m unittest tests/integration/test_stage54b.py` |

## Functional suite

`tests/functional/test_stack.py` exercises the stack with real data flow and writes a
machine-readable report to `tests/functional_results.json`. It uses only the Python
standard library and reads credentials from `.env` without printing them.

```bash
python3 tests/functional/test_stack.py
```

## Integration suite

`tests/integration/test_stage54b.py` verifies that the Stage 5.4.B artifacts exist and
that all recorded outcomes passed. It reads files relative to the repository root and
does not contact any service.

```bash
python3 -m unittest tests/integration/test_stage54b.py
```
