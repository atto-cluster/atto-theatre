# Testing

This repo is qualified by a Rust contract model plus an Atto fixture, per
the mandatory language policy in README.md: Rust and Atto are the only
implementation and testing languages, negative cases are required, skipped
cases never count as passing, and runs record exact revisions and outcomes.

## How to run

```bash
cargo test --all-targets
```

The CI contract workflow (`.github/workflows/contract.yml`) runs the same
command on every push and pull request.

## Rust contract model — `tests/model.rs`

A std-only model of the theatre contract: total scene outcomes, bounded
actor mailboxes, single-fire cues and checkpoint cancellation. Each rule
carries a positive and a negative case:

- `a_scene_completes_or_cancels_neither_silently` — the outcome is total.
- `actor_mailboxes_are_bounded` — overflow is a named failure.
- `a_cue_fires_at_most_once` — slow consumers do not double-fire.
- `cancellation_stops_at_a_checkpoint` — never mid-step.

Seeded tests use a deterministic LCG so a failure is replayable from the
same seed.

## Atto fixture — `atto/theatre.atto`

The same rules expressed in Atto. Marked NOT_EXECUTED: the Atto backend
for this repo is not yet verified, so the fixture is a written contract,
not a passing test, until a backend runs it. Outcomes will be recorded
here with the exact revision.

## Qualification areas

Derived from the README mission: scenes, actors, cues and cancellation
as a choreography runtime. Covered today by the cases above; scene
composition across ensembles is tracked as an issue in this repo.