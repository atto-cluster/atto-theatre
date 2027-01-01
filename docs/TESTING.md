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

## Proxy actors — `tests/proxies.rs`

Compiled Atto actors in separate processes, over TCP and mutual TLS, with five Raft
voters that decide who owns the remote actor. Build the two programs first
(`guests/build.sh`), then:

```bash
ATTO_FRONT=programs/front/native-cli ATTO_STAGE=programs/stage/native-cli \
  cargo test --features proxies --test proxies -- --nocapture
```

The tests cover normal calls and their order, a lost answer, an owner killed after it
ran a call, a paused owner, a replaced owner that still runs, an unreachable actor,
wrong certificates and sender IDs, and random network faults
(`ATTO_CHAOS_SECONDS`, 10 unless set). `.github/workflows/proxies.yml` runs them with
pinned revisions of the compiler and the runtime. Not covered here: OCI containers.

`tests/machines.rs` puts the callers, each owner and each journal node on a host of its
own, and pulls their cables. Nobody is told when that happens, unlike when a connection
is closed. It needs root on Linux. `.github/workflows/machines.yml` runs it, with two
deliberately broken versions that it must catch.

`tests/journal.rs` does the same for an actor whose state is in a journal, with five
journal nodes. An owner is killed after a call was saved and before anyone hears of it,
one is frozen, replaced and woken, one hands over, and the last test kills owners and
connections at random. It needs the feature `journal` and these programs of
[atto-eventlog.rs](https://github.com/atto-open-infra/atto-eventlog.rs):

```bash
ATTO_FRONT=programs/front/native-cli ATTO_LEDGER=programs/ledger/native-cli \
ATTO_JOURNAL_NODE=atto-eventlog-net ATTO_JOURNAL_OWNER=atto-eventlog-owner \
  cargo test --features journal --test journal -- --nocapture --test-threads 2
```

The variables need full paths.

## Atto fixture — `atto/theatre.atto`

The same rules expressed in Atto. Marked NOT_EXECUTED: the Atto backend
for this repo is not yet verified, so the fixture is a written contract,
not a passing test, until a backend runs it. Outcomes will be recorded
here with the exact revision.

## Qualification areas

Derived from the README mission: scenes, actors, cues and cancellation
as a choreography runtime. Covered today by the cases above; scene
composition across ensembles is tracked as an issue in this repo.