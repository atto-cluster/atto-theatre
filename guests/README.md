# Proxy actors

A proxy actor is a local actor that stands in for an actor in another process or on
another machine. Its callers send it ordinary messages and always get one outcome
for each call:

| Outcome | Meaning |
|---|---|
| `Processed { reply }` | The remote actor handled the call. |
| `Refused { why }` | It did not run. |
| `Unknown` | It was written to a connection, and may have run. |

```text
 process A                                          process B
 front/main.atto            Rust          Rust      stage/main.atto
 Caller <-> Proxy <-lines-> atto-proxy <--mTLS--> atto-stage <-lines-> Door <-> Counter
```

| Part | Decides |
|---|---|
| `delivery.atto` | The rules: when to resend, what a lost connection means, what runs |
| `Proxy` | The caller's queue, call numbers, resending, outcomes |
| `Door` | Whether a call is for this owner, and whether it ran already |
| `Counter` | Nothing about processes. It is an ordinary actor. |
| `atto-proxy`, `atto-stage` | Nothing about delivery. They move frames and report what happened. |
| `Route::committed` | Who the owner is. The answer comes only from the committed Raft directory. |

`delivery.atto` is a copy of `stdlib/core/distributed/delivery.atto` in
atto-common-source (`std.distributed.delivery`). Change it there. CI compares them.

## Two kinds of remote actor

| Program of `atto-stage` | State | After the owner dies, a call that may have run |
|---|---|---|
| `stage/main.atto` | In memory. The next owner starts from nothing. | is `Unknown` |
| `ledger/main.atto` | In the journal of [atto-eventlog.rs](https://github.com/atto-open-infra/atto-eventlog.rs). The next owner goes on. | goes to the next owner, which answers it from the journal or runs it |

```text
 atto-stage <-lines-> atto-eventlog-owner <-lines-> Door -> Counter   (ledger/main.atto)
                             |
                       five journal nodes
```

The journal saves a change, the answer and the ID of the call in one step. The ID is
the sender, the session and the number. So a call that comes again gets its first
answer, from any owner.

A route says `journal` or `memory`. A proxy sends a doubtful call to a new owner only
if every earlier write of it also went to an owner with a journal. Say `journal` only
if all owners use the same stream: nothing checks it, and a call could run twice.

Two numbers guard the actor. The epoch of the directory decides where calls go. The
epoch of the journal decides who can save. An owner that was replaced without hearing
of it can save nothing, so it answers nothing and ends.

## What it guarantees

- One caller's calls to one remote actor run in order, one at a time.
- A call on the wrong route leaves the active connection and its remembered
  answer in place. A new epoch may reuse the old incarnation number. A proxy
  treats that as a change of owner even if the number matches.
- The proxy, the doors and the journal counter serialize their own messages.
  After activation, unexpected replay messages close the journal counter
  without publishing a change.
- A call runs at most once in one owner process, however often it is sent again.
- Without a journal, a call is never sent again to a *new* owner if the last one may
  have run it. Its outcome is then `Unknown`. A call that certainly did not run goes to
  the new owner.
- With a journal, a call runs at most once among all owners.
- An owner that has heard of a later epoch runs nothing more.
- A peer can only use the sender IDs that its certificate allows.
- Queues are bounded: 16 waiting calls for each proxy, 64 connections for each stage.
  More calls are refused as `full`.
- If an actor fails, the runtime keeps its state but drops its mailbox, so no number is
  used twice, but some calls may never get an outcome. The limits above prevent the one
  known cause, a full mailbox. After the fourth failure in a short time the process ends.

## What it does not do

- **No storage for callers and proxies.** If process A ends, its open calls are lost to
  it, and nobody asks for their answers.
- **Without a journal, an owner that is cut off from the cluster** does not hear of its
  successor. Callers that still have the old route and can reach it are still served.
- **`Counter` of `ledger` counts to 999999999999999.** It answers a call that would pass
  that with `full:TOTAL` and changes nothing. It ignores a snapshot that it cannot read
  and gets all events instead.
- **Receipts are never deleted.** The journal keeps one for each call, also for calls
  that change nothing.
- **No typed `request()`.** Generic proxies, and actors that await a reply, need more
  from the compiler. The programs here have two fixed callers and one fixed actor.
- **One connection and one thread for each proxy.** The proxy IPC design in atto-spec
  asks for shared connections, so this does not suit thousands of proxies yet.
- **Physically separate computers are not tested.** `tests/machines.rs` gives each host
  its own network and cable, but all of them run on one Linux computer.

## Running it

`atto-proxy DIRECTORY PROGRAM` and `atto-stage DIRECTORY PROGRAM` read `ca.der`,
`cert.der`, `key.der` and `carrier.conf` from the directory.

`carrier.conf` of `atto-proxy`. `patience_ms` is how long calls wait for a connection:

```text
answer_ms 2000
patience_ms 5000
proxy alice 1 3
proxy bob 2 3
```

Each `proxy` line has the proxy's name, its sender ID and the remote actor's ID.

`carrier.conf` of `atto-stage`. Each `peer` line has a certificate and the sender IDs
that it may use. A connection without a call for `idle_ms` is closed, and the proxy
opens a new one:

```text
listen 127.0.0.1:0
actor 3
idle_ms 30000
peer front.der 1 2
```

With a journal, add the line `journal STREAM`, and make PROGRAM the journal's host:

```text
atto-stage DIRECTORY atto-eventlog-owner JOURNAL_DIRECTORY ledger/native-cli
```

`STREAM` is the name in its `owner.conf`, and the same as in `ledger/main.atto`:
`counter`. That host accepts lines of at most 128 bytes, so a call with a long body is
refused as `long`. A new owner waits until the last one hands over, or is silent for
one lease of the journal.

| Program | Reads | Writes |
|---|---|---|
| `atto-proxy` | `route PROXY EPOCH INCARNATION ADDRESS NAME MEMORY`, `ask CALLER TOKEN BODY` | `CALLER TOKEN processed TEXT`, `... refused WHY`, `... unknown` |
| `atto-stage` | `owner EPOCH INCARNATION` | `listening ADDRESS` |

`MEMORY` is `memory` or `journal`. The first `owner` line says what this process owns,
and only then does it listen. A later one says who replaced it: with a journal, the
process then hands over and ends. Both carriers stop when their input ends. A body,
token or answer is one word of printable ASCII, at most 1024 bytes.

## Lines between a carrier and its program

An ID numbers the calls of one proxy from 1. A session is the start time of the
`atto-proxy` process in milliseconds, so that a later run can use the same numbers.
If the clock goes back between two runs, the stage ignores the later one, and its calls
become `Unknown`.

To `front`:

```text
ask CALLER TOKEN BODY
up PROXY EPOCH INCARNATION MEMORY     connected to this owner
down PROXY                     the connection broke; a written call may have run
returned PROXY ID              the last write did not run; not connected now
giveup PROXY                   no connection for too long
processed PROXY ID TEXT
refused PROXY ID WHY
```

From `front`: `send PROXY ID EPOCH INCARNATION BODY` and `said CALLER TOKEN OUTCOME`.

To `stage`:

```text
owner EPOCH INCARNATION
deliver SENDER SESSION EPOCH INCARNATION ID BODY
```

From `stage`:

```text
processed SENDER SESSION ID TEXT
refused SENDER SESSION ID WHY
returned SENDER SESSION ID EPOCH     not the owner for this epoch; it did not run
```

`ledger` gets these lines through `atto-eventlog-owner`, which adds `ask` and removes
`reply`. Its README describes the lines about events. `CALL` is `SENDER-SESSION-ID`:

```text
ask counter CALL deliver EPOCH INCARNATION BODY
ask counter owner owner EPOCH INCARNATION
```

It answers each once: `reply counter CALL processed TEXT`, `... refused WHY`,
`... returned EPOCH`, or `... none` if the proxy must hear nothing.

On the wire a call is a `Send` frame with schema `CALL`. Its answer is a `Send` frame
back, with schema `ANSWER`, or `Stale` for `returned` (`src/remote.rs`).
