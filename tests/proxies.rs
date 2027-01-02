//! Proxy actors and the actor that they stand for, in separate processes: compiled
//! Atto programs, carried over mutual TLS. Five Raft voters decide who owns the
//! actor, and only the committed directory makes a route.
//! ATTO_FRONT and ATTO_STAGE name the programs. ATTO_CHAOS_SECONDS is the length of
//! the last test, 10 unless set.
mod support;

use atto_theatre::remote::Route;
use std::collections::HashSet;
use std::process::Command;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::{Duration, Instant, SystemTime};
use support::*;

#[test]
fn local_actors_call_a_remote_one() {
    let mut world = World::new();
    let (_stage, mut front) = world.usual();
    assert_eq!(front.call("alice", "add:5"), "processed total:5");
    assert_eq!(front.call("bob", "add:10"), "processed total:15");
    assert_eq!(front.call("alice", "nonsense"), "processed unreadable:15");
    // One caller's calls run in the order in which it made them.
    let tokens: Vec<_> = (0..12).map(|_| front.ask("alice", "add:1")).collect();
    for (i, token) in tokens.iter().enumerate() {
        assert_eq!(front.outcome(token), format!("processed total:{}", 16 + i));
    }
}

#[test]
fn a_burst_of_calls_gets_an_outcome_each() {
    let mut world = World::new();
    let (_stage, mut front) = world.usual();
    let tokens: Vec<_> = (0..3000).map(|_| front.ask("alice", "add:1")).collect();
    let outcomes: Vec<_> = tokens.iter().map(|t| front.outcome(t)).collect();
    let full = outcomes.iter().filter(|o| *o == "refused full").count();
    let ran = outcomes.iter().filter(|o| o.starts_with("processed "));
    assert_eq!(ran.count() + full, 3000);
    let total = format!("processed total:{}", 3000 - full);
    assert_eq!(front.call("bob", "add:0"), total);
}

/// The start time of a front is its session. The next one numbers from 1 again.
#[test]
fn a_call_gets_no_answer_that_belongs_to_an_earlier_session() {
    let program = std::env::var("ATTO_STAGE").expect("ATTO_STAGE");
    let mut command = Command::new(program);
    command.args(["--carriers", "2", "--"]);
    let mut stage = Process::spawn(command);
    let calls: String = (1..=30)
        .map(|s| format!("deliver 1 {s} 1 1 1 add:1\n"))
        .collect();
    stage.tell(&format!("owner 1 1\n{}", calls.trim_end()));
    loop {
        let line = stage.lines.recv_timeout(Duration::from_secs(60)).unwrap();
        if let Some(reply) = line.strip_prefix("processed 1 30 1 ") {
            assert_eq!(reply, "total:30");
            break;
        }
    }
}

#[test]
fn a_lost_answer_is_repeated_and_the_call_runs_once() {
    let mut world = World::new();
    let (stage, mut front) = {
        let (stage, _) = world.place(1, 11);
        (stage, world.front("front", [1, 2]))
    };
    let relay = Relay::new(stage.address);
    front.route("alice", &world.route(&stage, relay.address).unwrap());
    assert_eq!(front.call("alice", "add:1"), "processed total:1");
    relay.answers.store(LOSE, Ordering::SeqCst);
    assert_eq!(front.call("alice", "add:1"), "processed total:2");
    assert_eq!(
        relay.answers.load(Ordering::SeqCst),
        PASS,
        "no answer was lost"
    );
    assert_eq!(front.call("alice", "add:0"), "processed total:2");
}

#[test]
fn a_call_that_died_with_its_owner_is_unknown() {
    let mut world = World::new();
    let (first, _) = world.place(1, 11);
    let mut front = world.front("front", [1, 2]);
    let relay = Relay::new(first.address);
    front.route("alice", &world.route(&first, relay.address).unwrap());
    front.route("bob", &world.route(&first, first.address).unwrap());
    assert_eq!(front.call("alice", "add:1"), "processed total:1");
    relay.answers.store(HOLD, Ordering::SeqCst);
    let lost = front.ask("alice", "add:5");
    let behind = front.ask("alice", "add:7");
    front.until("bob", 6);
    drop(first);
    let (second, _) = world.place(2, 12);
    let route = world.route(&second, second.address).unwrap();
    front.route("alice", &route);
    // The new owner never saw it, but the last one may have run it. It did.
    assert_eq!(front.outcome(&lost), "unknown");
    assert_eq!(front.outcome(&behind), "processed total:7");
}

#[test]
fn a_paused_owner_runs_the_call_once() {
    let mut world = World::new();
    let (stage, mut front) = world.usual();
    assert_eq!(front.call("alice", "add:1"), "processed total:1");
    stage.process.signal("-STOP");
    let token = front.ask("alice", "add:1");
    thread::sleep(Duration::from_millis(ANSWER_MS + 500));
    stage.process.signal("-CONT");
    assert_eq!(front.outcome(&token), "processed total:2");
    assert_eq!(front.call("bob", "add:0"), "processed total:2");
}

#[test]
fn a_replaced_owner_turns_calls_away() {
    let mut world = World::new();
    let (mut first, mut front) = world.usual();
    let old = world.route(&first, first.address).unwrap();
    assert_eq!(front.call("alice", "add:1"), "processed total:1");
    let (second, epoch) = world.place(2, 12);
    assert_eq!(
        world.route(&first, first.address),
        None,
        "no longer the owner"
    );
    let new = world.route(&second, second.address).unwrap();
    first.process.tell(&format!("owner {epoch} 12"));
    // `first` still runs and is still connected. Wait until it knows: then a call
    // comes back without having run, and its caller hears so.
    let end = Instant::now() + Duration::from_secs(60);
    while front.call("bob", "add:0") != "refused unreachable" {
        assert!(Instant::now() < end);
    }
    // A call that came back goes to the next owner. Nobody needs to doubt it.
    let token = front.ask("alice", "add:3");
    thread::sleep(Duration::from_millis(500));
    front.route("alice", &new);
    assert_eq!(front.outcome(&token), "processed total:3");
    // Late news of the last owner changes nothing.
    front.route("alice", &old);
    assert_eq!(front.call("alice", "add:3"), "processed total:6");
}

#[test]
fn an_unreachable_actor_is_refused_until_it_returns() {
    let mut world = World::new();
    let mut front = world.front("front", [1, 2]);
    assert_eq!(front.call("alice", "add:1"), "refused unreachable");
    let (stage, _) = world.place(1, 11);
    front.route("alice", &world.route(&stage, stage.address).unwrap());
    let end = Instant::now() + Duration::from_secs(60);
    loop {
        match &front.call("alice", "add:1")[..] {
            "processed total:1" => break,
            other => assert_eq!(other, "refused unreachable"),
        }
        assert!(Instant::now() < end);
        thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn strangers_reach_nothing() {
    let mut world = World::new();
    let (stage, mut front) = world.usual();
    let route = world.route(&stage, stage.address).unwrap();
    // A certificate of the same authority that the stage does not know.
    let mut stranger = world.front("stranger", [1, 2]);
    stranger.route("alice", &route);
    let outcome = stranger.call("alice", "add:100");
    assert!(!outcome.starts_with("processed"), "{outcome}");
    // A known certificate with the ID of a sender that is not its own.
    let mut liar = world.front("front", [1, 9]);
    liar.route("bob", &route);
    let outcome = liar.call("bob", "add:100");
    assert!(!outcome.starts_with("processed"), "{outcome}");
    // A route to a server with another name.
    let mut lost = world.front("front", [1, 2]);
    lost.route(
        "bob",
        &Route {
            name: "other.local".into(),
            ..route
        },
    );
    assert_eq!(lost.call("bob", "add:100"), "refused unreachable");
    assert_eq!(front.call("bob", "add:1"), "processed total:1");
}

#[test]
fn no_call_runs_twice_on_a_network_that_keeps_failing() {
    let seconds = std::env::var("ATTO_CHAOS_SECONDS").map_or(10, |s| s.parse().unwrap());
    let mut world = World::new();
    let (stage, _) = world.place(1, 11);
    let mut front = world.front("front", [1, 2]);
    let relay = Relay::new(stage.address);
    for proxy in ["alice", "bob"] {
        front.route(proxy, &world.route(&stage, relay.address).unwrap());
    }
    let now = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap();
    let mut random = now.as_nanos() as u64 | 1;
    println!("seed {random}");
    let end = Instant::now() + Duration::from_secs(seconds);
    let cutter = thread::spawn(move || {
        let mut cuts = 0;
        while Instant::now() < end {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            thread::sleep(Duration::from_millis(random % 150));
            // A fault that hit nothing ends here, or no connection would ever open.
            relay.answers.store(PASS, Ordering::SeqCst);
            match random >> 32 & 1 {
                0 => relay.cut(),
                _ => relay.answers.store(LOSE, Ordering::SeqCst),
            }
            cuts += 1;
        }
        relay.answers.store(PASS, Ordering::SeqCst);
        (relay, cuts)
    });
    let (mut processed, mut doubt, mut refused) = (0, 0, 0);
    let mut totals = HashSet::new();
    let mut last = [0; 2];
    while !cutter.is_finished() {
        let tokens = ["alice", "bob"].map(|c| [front.ask(c, "add:1"), front.ask(c, "add:1")]);
        for (caller, token) in tokens
            .iter()
            .enumerate()
            .flat_map(|(c, t)| t.iter().map(move |t| (c, t)))
        {
            let outcome = front.outcome(token);
            if let Some(total) = outcome.strip_prefix("processed total:") {
                let total: u64 = total.parse().unwrap();
                assert!(totals.insert(total), "two calls made the total {total}");
                assert!(total > last[caller], "out of order");
                last[caller] = total;
                processed += 1;
            } else if outcome == "unknown" {
                doubt += 1;
            } else {
                assert!(outcome.starts_with("refused "), "{outcome}");
                refused += 1;
            }
        }
    }
    let (_relay, cuts) = cutter.join().unwrap();
    let end = Instant::now() + Duration::from_secs(60);
    let total = loop {
        let outcome = front.call("alice", "add:0");
        if let Some(total) = outcome.strip_prefix("processed total:") {
            break total.parse::<u64>().unwrap();
        }
        assert!(Instant::now() < end);
    };
    println!(
        "{processed} processed, {doubt} unknown, {refused} refused, {cuts} faults, total {total}"
    );
    assert!(processed > 0 && cuts > 0);
    assert!((processed..=processed + doubt).contains(&total));
}

#[test]
fn a_wrong_route_cannot_retire_a_senders_answer() {
    let mut command = Command::new(program("ATTO_STAGE"));
    command.args(["--carriers", "2", "--"]);
    let mut stage = Process::spawn(command);
    stage.tell("owner 2 11");
    let call = "deliver 1 5 2 11 1 add:3";
    for (input, answer) in [
        (call, "processed 1 5 1 total:3"),
        ("deliver 1 6 1 11 1 add:9", "returned 1 6 1 1"),
        (call, "processed 1 5 1 total:3"),
        ("deliver 1 6 2 12 1 add:9", "returned 1 6 1 2"),
        ("deliver 1 5 2 11 2 add:1", "processed 1 5 2 total:4"),
        ("deliver 1 6 2 11 1 add:2", "processed 1 6 1 total:6"),
    ] {
        stage.tell(input);
        assert_eq!(
            stage.lines.recv_timeout(Duration::from_secs(10)).unwrap(),
            answer
        );
    }
}

#[test]
fn a_new_epoch_reusing_an_incarnation_cannot_retry_a_memory_call() {
    let mut command = Command::new(program("ATTO_FRONT"));
    command.args(["--carriers", "2", "--"]);
    let mut front = Process::spawn(command);
    front.tell("up alice 1 11 memory");
    front.tell("ask alice op add:1");
    assert_eq!(
        front.lines.recv_timeout(Duration::from_secs(10)).unwrap(),
        "send alice 1 1 11 add:1"
    );
    front.tell("down alice");
    front.tell("up alice 2 11 memory");
    assert_eq!(
        front.lines.recv_timeout(Duration::from_secs(10)).unwrap(),
        "said alice op unknown"
    );
}

#[test]
fn a_wrong_route_cannot_displace_the_connection_of_a_valid_session() {
    use atto_theatre::remote::{answer_to, returns, CALL, PROCESSED};
    use atto_wire::{Frame, Kind};
    use std::io::Write;
    let mut world = World::new();
    let (stage, epoch) = world.place(1, 11);
    let dir = world.dir.path().join("front");
    let file = |name| std::fs::read(dir.join(name)).unwrap();
    let connect = || {
        let io = atto_transport::connect(
            stage.address,
            "localhost".into(),
            file("ca.der"),
            file("cert.der"),
            file("key.der"),
        )
        .unwrap();
        io.sock
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        io
    };
    let call = Frame {
        kind: Kind::Send,
        schema: CALL,
        sender: 1,
        actor: ACTOR,
        correlation: 1,
        incarnation: 11,
        epoch,
        payload: [5u64.to_be_bytes().as_slice(), b"add:1"].concat(),
    };
    let wrong = Frame {
        epoch: epoch + 1,
        payload: [6u64.to_be_bytes().as_slice(), b"add:9"].concat(),
        ..call.clone()
    };
    let mut valid = connect();
    let mut stale = connect();
    for (io, request) in [(&mut valid, &call), (&mut stale, &wrong)] {
        request.write(&mut *io).unwrap();
        io.flush().unwrap();
        let reply = Frame::read(io).unwrap();
        if request == &wrong {
            assert!(returns(request, &reply));
        } else {
            assert_eq!(
                answer_to(request, &reply),
                Some((PROCESSED, "total:1".into()))
            );
        }
    }
    call.write(&mut valid).unwrap();
    valid.flush().unwrap();
    let reply = Frame::read(&mut valid).unwrap();
    assert_eq!(
        answer_to(&call, &reply),
        Some((PROCESSED, "total:1".into()))
    );
}
