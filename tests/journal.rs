//! Proxy actors for an actor whose state is in a journal. Five journal nodes of
//! atto-eventlog.rs keep it, so calls survive the process that ran them.
//! `Cargo.toml` names the variables that this needs. ATTO_CHAOS_SECONDS is the length
//! of the last test, 15 unless set.
mod support;

use atto_theatre::remote::Route;
use std::collections::HashSet;
use std::fs;
use std::net::{SocketAddr, TcpListener};
use std::process::{Child, Command};
use std::sync::atomic::Ordering;
use std::thread;
use std::time::{Duration, Instant, SystemTime};
use support::*;

/// How long a silent owner keeps the actor.
const LEASE_MS: u64 = 1000;
/// Longer than it takes to start the next owner.
const LONG: u64 = 30_000;

struct Journal {
    world: World,
    nodes: Vec<(String, Child)>,
    clients: Vec<String>,
}

impl Drop for Journal {
    fn drop(&mut self) {
        for (_, node) in &mut self.nodes {
            let _ = node.kill();
            let _ = node.wait();
        }
    }
}

impl Journal {
    fn new() -> Self {
        let world = World::new();
        world.member("acme", "acme");
        let dirs: Vec<_> = (1..=5)
            .map(|id| world.member(&format!("journal-{id}"), &format!("node-{id}")))
            .collect();
        // All are open until the last is chosen, so that no two are the same.
        let open: Vec<_> = (0..10)
            .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let at: Vec<_> = open
            .iter()
            .map(|s| s.local_addr().unwrap().to_string())
            .collect();
        drop(open);
        for (i, dir) in dirs.iter().enumerate() {
            let mut conf = format!(
                "node {}\ngroup theatre\npeers {}\nclients {}\nlease {LEASE_MS}\ntenant acme acme.der\n",
                i + 1, at[i], at[i + 5]
            );
            let acme = world.dir.path().join("acme/cert.der");
            fs::copy(acme, format!("{dir}/acme.der")).unwrap();
            for (j, other) in dirs.iter().enumerate().filter(|(j, _)| *j != i) {
                conf += &format!("peer {} {} node-{}.der\n", j + 1, at[j], j + 1);
                fs::copy(
                    format!("{other}/cert.der"),
                    format!("{dir}/node-{}.der", j + 1),
                )
                .unwrap();
            }
            fs::write(format!("{dir}/node.conf"), conf).unwrap();
        }
        let node = program("ATTO_JOURNAL_NODE");
        let start = |dir: &String| Command::new(&node).arg(dir).spawn().unwrap();
        let mut nodes: Vec<_> = dirs.iter().map(|dir| (dir.clone(), start(dir))).collect();
        // Another test can have taken a port in between, for a moment.
        for _ in 0..10 {
            thread::sleep(Duration::from_millis(50));
            for (dir, node) in &mut nodes {
                if node.try_wait().unwrap().is_some() {
                    *node = start(dir);
                }
            }
        }
        Self {
            world,
            nodes,
            clients: at[5..].to_vec(),
        }
    }

    /// An owner that reads its state from the journal. It is ready when this returns.
    fn place(&mut self, node: u64) -> (Stage, u64) {
        self.place_program(node, &[program("ATTO_LEDGER")])
    }

    fn place_program(&mut self, node: u64, program: &[String]) -> (Stage, u64) {
        let dir = self.world.dir.path().join(format!("owner-{node}"));
        fs::create_dir(&dir).unwrap();
        for file in ["ca.der", "cert.der", "key.der"] {
            fs::copy(
                self.world.dir.path().join("acme").join(file),
                dir.join(file),
            )
            .unwrap();
        }
        let members = self.clients.iter().enumerate();
        let mut conf: String = members
            .map(|(i, at)| format!("member {} {at}\n", i + 1))
            .collect();
        conf += &format!("stream counter acme theatre counter {ACTOR}\n");
        fs::write(dir.join("owner.conf"), conf).unwrap();
        let owner = support::program("ATTO_JOURNAL_OWNER");
        let mut command = vec![owner, dir.to_str().unwrap().into()];
        command.extend_from_slice(program);
        self.world
            .place_program(node, node + 10, "journal counter\n", &command)
    }

    /// An owner that is killed when the journal has saved call `id` of a proxy, before
    /// its actor hears of it.
    fn place_killed_at(&mut self, node: u64, id: u64) -> (Stage, u64) {
        let script = format!(
            r#"while read -r line; do
                case "$line" in "saved counter "*-{id}) kill -9 $PPID; exit;; esac; echo "$line"
            done | "$0""#
        );
        self.place_program(
            node,
            &["sh".into(), "-c".into(), script, program("ATTO_LEDGER")],
        )
    }

    fn route(&self, stage: &Stage, address: SocketAddr) -> Route {
        let route = self.world.route(stage, address).unwrap();
        Route {
            journal: true,
            ..route
        }
    }
}

#[test]
fn the_next_owner_answers_a_call_that_died_with_the_last() {
    let mut journal = Journal::new();
    let (first, _) = journal.place_killed_at(1, 2);
    let mut front = journal.world.patient_front("front", [1, 2], LONG);
    front.route("alice", &journal.route(&first, first.address));
    assert_eq!(front.call("alice", "add:1"), "processed total:1");
    let died = front.ask("alice", "add:5");
    let behind = front.ask("alice", "add:7");
    let (second, _) = journal.place(2);
    front.route("alice", &journal.route(&second, second.address));
    assert_eq!(front.outcome(&died), "processed total:6");
    assert_eq!(front.outcome(&behind), "processed total:13");
}

/// The same, but the first route does not promise a journal.
#[test]
fn a_call_stays_unknown_if_one_owner_had_no_journal() {
    let mut journal = Journal::new();
    let (first, _) = journal.place_killed_at(1, 1);
    let mut front = journal.world.patient_front("front", [1, 2], LONG);
    front.route(
        "alice",
        &journal.world.route(&first, first.address).unwrap(),
    );
    let died = front.ask("alice", "add:5");
    let (second, _) = journal.place(2);
    front.route("alice", &journal.route(&second, second.address));
    assert_eq!(front.outcome(&died), "unknown");
    assert_eq!(front.call("alice", "add:1"), "processed total:6");
}

/// The first owner never hears of the second one. Only the journal stops it.
#[test]
fn an_owner_that_was_cut_off_can_change_nothing() {
    let mut journal = Journal::new();
    let (first, _) = journal.place(1);
    let mut front = journal.world.patient_front("front", [1, 2], LONG);
    for proxy in ["alice", "bob"] {
        front.route(proxy, &journal.route(&first, first.address));
    }
    assert_eq!(front.call("alice", "add:1"), "processed total:1");
    assert_eq!(front.call("bob", "add:1"), "processed total:2");
    first.process.signal_all("-STOP");
    let (second, _) = journal.place(2);
    front.route("alice", &journal.route(&second, second.address));
    assert_eq!(front.call("alice", "add:10"), "processed total:12");
    first.process.signal_all("-CONT");
    // Bob still has the old route.
    let late = front.ask("bob", "add:100");
    thread::sleep(Duration::from_millis(ANSWER_MS));
    assert_eq!(front.call("alice", "add:0"), "processed total:12");
    front.route("bob", &journal.route(&second, second.address));
    assert_eq!(front.outcome(&late), "processed total:112");
}

#[test]
fn an_owner_hands_over_its_state() {
    let mut journal = Journal::new();
    let (mut first, _) = journal.place(1);
    let mut front = journal.world.patient_front("front", [1, 2], LONG);
    front.route("alice", &journal.route(&first, first.address));
    // More than one snapshot, of almost the largest total.
    let start = 999_999_999_999_000u64;
    let first_answer = front.call("alice", &format!("add:{start}"));
    assert_eq!(first_answer, format!("processed total:{start}"));
    for i in start + 1..=start + 120 {
        assert_eq!(front.call("alice", "add:1"), format!("processed total:{i}"));
    }
    let total = start + 120;
    let full = front.call("alice", "add:880");
    assert_eq!(full, format!("processed full:{total}"));
    let digits = front.call("alice", "add:1000000000000000");
    assert_eq!(digits, format!("processed unreadable:{total}"));
    let long = format!("add:{}", "1".repeat(200));
    assert_eq!(front.call("alice", &long), "refused long");
    // A later epoch than any that the directory gives here.
    first.process.tell("owner 999 99");
    assert!(first.process.child.wait().unwrap().success());
    let (second, _) = journal.place(2);
    front.route("alice", &journal.route(&second, second.address));
    let next = front.call("alice", "add:879");
    assert_eq!(next, "processed total:999999999999999");
}

fn ledger() -> Process {
    let mut command = Command::new(program("ATTO_LEDGER"));
    command.args(["--carriers", "2", "--"]);
    Process::spawn(command)
}

/// What the actors say to the journal's host, which is this test here.
#[test]
fn a_snapshot_that_cannot_be_read_is_ignored() {
    let wait = Duration::from_secs(30);
    for (saved, at) in [
        ("50 v1:999999999999999", 50),
        ("50 v1:0", 50),
        ("50 v1:1999999999999998", 0),
        ("50 v1:-5", 0),
        ("50 v1:", 0),
        ("50 v2:7", 0),
    ] {
        let mut ledger = ledger();
        ledger.tell(&format!("restore counter {saved}"));
        ledger.tell("page counter");
        let line = ledger.lines.recv_timeout(wait).unwrap();
        assert_eq!(line, format!("at counter {at}"), "{saved}");
    }
}

/// An owner that lost the actor stays silent, whatever the journal still says.
#[test]
fn late_news_from_the_journal_opens_nothing() {
    for news in [
        "saved counter 1-5-1",
        "repeated counter 1-5-1 total:3",
        "conflict counter 1-5-1",
        "ready counter",
    ] {
        let mut ledger = ledger();
        let mut say = |lines: &[&str], answer: &str| {
            lines.iter().for_each(|line| ledger.tell(line));
            let line = ledger.lines.recv_timeout(Duration::from_secs(30)).unwrap();
            assert_eq!(line, answer, "{news}");
        };
        say(
            &["ready counter", "ask counter owner owner 1 11"],
            "reply counter owner none",
        );
        say(
            &["ask counter 1-5-1 deliver 1 11 add:3"],
            "append counter 1-5-1 0 add:3 3 total:3",
        );
        say(&["lost counter"], "reply counter 1-5-1 none");
        say(
            &[news, "ask counter 1-5-2 deliver 1 11 add:1"],
            "reply counter 1-5-2 none",
        );
    }
}

#[test]
fn every_call_runs_once_while_owners_and_connections_die() {
    let seconds = std::env::var("ATTO_CHAOS_SECONDS").map_or(15, |s| s.parse().unwrap());
    let mut journal = Journal::new();
    let mut front = journal.world.patient_front("front", [1, 2], LONG);
    let now = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap();
    let mut random = now.as_nanos() as u64 | 1;
    println!("seed {random}");
    let mut next = move || {
        random ^= random << 13;
        random ^= random >> 7;
        random ^= random << 17;
        random >> 16
    };
    let end = Instant::now() + Duration::from_secs(seconds);
    let (mut processed, mut doubt, mut owners, mut cuts) = (0u64, 0u64, 0, 0);
    let mut totals = HashSet::new();
    let mut last = [0; 2];
    let mut open: Vec<(usize, String)> = vec![];
    while Instant::now() < end {
        owners += 1;
        let (stage, _) = journal.place(owners);
        let relay = Relay::new(stage.address);
        for proxy in ["alice", "bob"] {
            front.route(proxy, &journal.route(&stage, relay.address));
        }
        // Killed while calls are open, after 0 to 19 rounds.
        for _ in 0..next() % 20 {
            for (who, token) in open.drain(..) {
                let outcome = front.outcome(&token);
                if outcome == "unknown" {
                    doubt += 1;
                    continue;
                }
                let total = outcome.strip_prefix("processed total:").expect(&outcome);
                let total: u64 = total.parse().unwrap();
                assert!(totals.insert(total), "two calls made the total {total}");
                assert!(total > last[who], "out of order");
                last[who] = total;
                processed += 1;
            }
            for (who, caller) in ["alice", "bob"].into_iter().enumerate() {
                for _ in 0..2 {
                    open.push((who, front.ask(caller, "add:1")));
                }
            }
            relay.answers.store(PASS, Ordering::SeqCst);
            match next() % 4 {
                0 => relay.cut(),
                1 => relay.answers.store(LOSE, Ordering::SeqCst),
                _ => continue,
            }
            cuts += 1;
        }
        thread::sleep(Duration::from_millis(next() % 30));
        drop(stage);
    }
    let (stage, _) = journal.place(owners + 1);
    for proxy in ["alice", "bob"] {
        front.route(proxy, &journal.route(&stage, stage.address));
    }
    for (_, token) in open {
        match front.outcome(&token).as_str() {
            "unknown" => doubt += 1,
            _ => processed += 1,
        }
    }
    let total = front.call("alice", "add:0");
    let total = total
        .strip_prefix("processed total:")
        .unwrap()
        .parse()
        .unwrap();
    println!("{processed} processed, {doubt} unknown, {owners} owners killed, {cuts} faults, total {total}");
    assert!(processed > 0 && owners > 1);
    assert!((processed..=processed + doubt).contains(&total));
}

#[test]
fn a_misrouted_session_does_not_supersede_the_journal_caller() {
    let mut ledger = ledger();
    ledger.tell("ready counter");
    for (input, answer) in [
        ("ask counter owner owner 2 11", "reply counter owner none"),
        (
            "ask counter 1-6-1 deliver 1 11 add:7",
            "reply counter 1-6-1 returned 1",
        ),
        (
            "ask counter 1-5-1 deliver 2 11 add:3",
            "append counter 1-5-1 0 add:3 3 total:3",
        ),
        (
            "saved counter 1-5-1",
            "reply counter 1-5-1 processed total:3",
        ),
    ] {
        ledger.tell(input);
        assert_eq!(
            ledger.lines.recv_timeout(Duration::from_secs(10)).unwrap(),
            answer
        );
    }
}

#[test]
fn recovery_messages_cannot_change_an_open_counter() {
    for late in [
        "restore counter 1 v1:20",
        "event counter 8",
        "page counter",
        "ready counter",
    ] {
        let mut ledger = ledger();
        ledger.tell("ready counter");
        ledger.tell("ask counter owner owner 2 11");
        let wait = Duration::from_secs(10);
        assert_eq!(
            ledger.lines.recv_timeout(wait).unwrap(),
            "reply counter owner none"
        );
        ledger.tell(late);
        ledger.tell("ask counter 1-5-1 deliver 2 11 add:3");
        assert_eq!(
            ledger.lines.recv_timeout(wait).unwrap(),
            "reply counter 1-5-1 none",
            "{late}"
        );
    }
}
