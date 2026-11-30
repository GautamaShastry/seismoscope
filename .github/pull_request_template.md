## Ticket
<!-- One ticket per PR, e.g. ING-003. Link tickets/<ID>.md and tickets/evidence/<ID>.md -->
Ticket: 
Status: READY FOR REVIEW <!-- IMPLEMENTED / PARTIAL / BLOCKED / READY FOR REVIEW; human acceptance is separate -->

## Summary
<!-- What changed and why, in a few bullets. Exact files touched. -->

## Evidence
| Check | Type (mock / live / manual) | Result |
|---|---|---|
| `python scripts/check.py` | mock | |
| | | |

## Acceptance criteria
| Criterion | PASS / FAIL / NOT RUN | Evidence |
|---|---|---|
| | | |

## Review checklist
- [ ] `python scripts/check.py` passes locally (ruff, format, mypy strict, unit tests)
- [ ] Only the assigned ticket's scope; no unrelated refactors
- [ ] New behavior has tests, including failure paths; no weakened assertions
- [ ] No spec/ADR change without an approved ADR; conflicts documented
- [ ] No secrets, credentials, raw data or response bodies in code, logs or fixtures
- [ ] UTC-aware timestamps; synthetic fixtures labeled
- [ ] New dependencies justified and pinned in `pyproject.toml`
- [ ] `tickets/STATUS.md` and evidence file updated

## Limitations, risks, spec conflicts
<!-- Known gaps, cost/security implications, open questions. -->
