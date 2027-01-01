//! Proxy actors on one host and the actor that they stand for on another. On one
//! Linux computer, each host is a network namespace: it has its own address and a
//! cable to a switch, and shares no network with the others. Needs root, and the
//! variables that `Cargo.toml` names for `proxies` and `journal`:
//!
//! ```sh
//! export CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUNNER="sudo --preserve-env"
//! cargo test --features journal --test machines -- --ignored --test-threads 1 --nocapture
//! ```
//!
//! `tests/proxies.rs` closes connections, which both sides notice at once. When a
//! cable is pulled nobody is told. Packets are lost, and what the kernel still holds
//! can arrive after the proxy has given up that connection and sent the call again.
//!
//! ATTO_CHAOS_SECONDS and ATTO_CHAOS_SEED change the tests that pull cables at random.
#![cfg(all(target_os = "linux", feature = "journal"))]
mod support;

use atto_replication::grant;
use atto_theatre::remote::Route;
use std::collections::HashSet;
use std::fs;
use std::ops::RangeInclusive;
use std::process::Command;
use std::sync::mpsc::channel;
use std::thread;
use std::time::{Duration, Instant};
use support::{program, pump, Front, Process, ACTOR, ANSWER_MS, PATIENCE_MS};

/// The host with the proxies. Hosts 1 and 2 are for owners of the actor.
const FRONT: u64 = 9;
/// The hosts of the journal: node 1 is on host 11.
const JOURNAL: RangeInclusive<u64> = 11..=15;
/// How long a silent owner keeps the actor in the journal.
const LEASE_MS: u64 = 1000;

fn hosts() -> impl Iterator<Item = u64> {
    [1, 2, FRONT].into_iter().chain(JOURNAL)
}

fn run(line: &str) -> Result<(), String> {
    let words: Vec<&str> = line.split_whitespace().collect();
    let output = Command::new(words[0]).args(&words[1..]).output();
    let output = output.map_err(|e| format!("{line}: {e}"))?;
    let error = String::from_utf8_lossy(&output.stderr);
    output
        .status
        .success()
        .then_some(())
        .ok_or(format!("{line}: {error}"))
}

fn sh(line: &str) {
    run(line).unwrap();
}

/// The cables. The switch has a namespace of its own, so that no firewall rule of
/// this computer applies.
struct Network;

impl Network {
    fn new() -> Self {
        Self::remove();
        let network = Self;
        sh("ip netns add stage-switch");
        sh("ip -n stage-switch link add switch type bridge");
        sh("ip -n stage-switch link set switch up");
        for id in hosts() {
            let inside = format!("-n stage-{id}");
            sh(&format!("ip netns add stage-{id}"));
            sh(&format!(
                "ip {inside} link add eth0 type veth peer name p{id} netns stage-switch"
            ));
            sh(&format!(
                "ip -n stage-switch link set p{id} master switch up"
            ));
            sh(&format!("ip {inside} addr add 10.78.0.{id}/24 dev eth0"));
            sh(&format!("ip {inside} link set eth0 up"));
            sh(&format!("ip {inside} link set lo up"));
            // About what two data centres of one city have, there and back.
            sh(&format!(
                "tc {inside} qdisc add dev eth0 root netem delay 2ms 1ms"
            ));
        }
        network
    }

    fn cable(&self, host: u64, works: bool) {
        let state = if works { "up" } else { "down" };
        sh(&format!("ip -n stage-switch link set p{host} {state}"));
    }

    fn remove() {
        for id in hosts() {
            let _ = run(&format!("ip netns del stage-{id}"));
        }
        let _ = run("ip netns del stage-switch");
    }
}

impl Drop for Network {
    fn drop(&mut self) {
        Self::remove();
    }
}

/// Start a program on one host. The test talks to it over pipes, which work without
/// the network, as an operator at its console would.
fn start(host: u64, command: &[String]) -> Process {
    // nsenter becomes the program, so killing it kills the program.
    let mut enter = Command::new("nsenter");
    enter.arg(format!("--net=/run/netns/stage-{host}"));
    enter.args(command);
    Process::spawn(enter)
}

/// The members of the cluster, and their hosts. Processes must be dropped before it.
struct World {
    members: support::World,
    /// Dropped before the network that they use.
    journal: Vec<Process>,
    network: Network,
}

impl World {
    fn new() -> Self {
        let members = support::World::new();
        for host in [1, 2] {
            let dir = members.member(&format!("host-{host}"), &format!("host-{host}.local"));
            let front = members.dir.path().join("front/cert.der");
            fs::copy(front, format!("{dir}/front.der")).unwrap();
        }
        Self {
            members,
            journal: vec![],
            network: Network::new(),
        }
    }

    /// With a journal that has each of its five nodes on a host of its own.
    fn with_journal() -> Self {
        let mut world = Self::new();
        let members = &world.members;
        members.member("acme", "acme");
        let dirs: Vec<_> = (1..=5)
            .map(|id| members.member(&format!("journal-{id}"), &format!("node-{id}")))
            .collect();
        for (host, dir) in JOURNAL.zip(&dirs) {
            let acme = members.dir.path().join("acme/cert.der");
            fs::copy(acme, format!("{dir}/acme.der")).unwrap();
            let mut conf = format!(
                "node {}\ngroup theatre\npeers 10.78.0.{host}:7001\nclients 10.78.0.{host}:7002\n\
                 lease {LEASE_MS}\ntenant acme acme.der\n",
                host - 10
            );
            for (other, from) in JOURNAL.zip(&dirs).filter(|(other, _)| *other != host) {
                let id = other - 10;
                conf += &format!("peer {id} 10.78.0.{other}:7001 node-{id}.der\n");
                fs::copy(format!("{from}/cert.der"), format!("{dir}/node-{id}.der")).unwrap();
            }
            fs::write(format!("{dir}/node.conf"), conf).unwrap();
            let node = [program("ATTO_JOURNAL_NODE"), dir.clone()];
            world.journal.push(start(host, &node));
        }
        world
    }

    /// Commit `host` as the owner, start it there, and give the route to it. This
    /// returns when it is ready. With a journal it has then read its state.
    fn place(&mut self, host: u64, incarnation: u64) -> (Process, Route) {
        let members = &mut self.members;
        grant(&mut members.group[0], ACTOR, host, incarnation).unwrap();
        pump(&mut members.group).unwrap();
        members.view.catch_up(&members.group[4]).unwrap();
        let (_, _, epoch) = members.view.lookup(ACTOR).unwrap();
        let path = members.dir.path().join(format!("host-{host}"));
        let dir = path.to_str().unwrap();
        let address = format!("10.78.0.{host}:7000");
        let mut conf =
            format!("listen {address}\nactor {ACTOR}\nidle_ms 30000\npeer front.der 1 2\n");
        let mut command = vec![env!("CARGO_BIN_EXE_atto-stage").into(), dir.into()];
        let journal = !self.journal.is_empty();
        if journal {
            conf += "journal counter\n";
            let owner = self.owner(host);
            command.extend([program("ATTO_JOURNAL_OWNER"), owner, program("ATTO_LEDGER")]);
        } else {
            command.push(program("ATTO_STAGE"));
        }
        fs::write(format!("{dir}/carrier.conf"), conf).unwrap();
        let mut owner = start(host, &command);
        owner.tell(&format!("owner {epoch} {incarnation}"));
        let line = owner.lines.recv_timeout(Duration::from_secs(60)).unwrap();
        assert_eq!(line, format!("listening {address}"));
        let (name, ready) = (format!("host-{host}.local"), (host, incarnation));
        let address = address.parse().unwrap();
        let route = Route::committed(&self.members.view, ACTOR, ready, address, &name).unwrap();
        (owner, Route { journal, ..route })
    }

    /// The directory of the journal's host program on `host`.
    fn owner(&self, host: u64) -> String {
        let root = self.members.dir.path();
        let dir = root.join(format!("owner-{host}"));
        fs::create_dir_all(&dir).unwrap();
        for file in ["ca.der", "cert.der", "key.der"] {
            fs::copy(root.join("acme").join(file), dir.join(file)).unwrap();
        }
        let members = JOURNAL.map(|h| format!("member {} 10.78.0.{h}:7002\n", h - 10));
        let conf =
            members.collect::<String>() + &format!("stream counter acme theatre counter {ACTOR}\n");
        fs::write(dir.join("owner.conf"), conf).unwrap();
        dir.to_str().unwrap().into()
    }

    fn front(&self, patience: u64) -> Front {
        let path = self.members.dir.path().join("front");
        let dir = path.to_str().unwrap();
        let conf = format!(
            "answer_ms {ANSWER_MS}\npatience_ms {patience}\n\
             proxy alice 1 {ACTOR}\nproxy bob 2 {ACTOR}\n"
        );
        fs::write(format!("{dir}/carrier.conf"), conf).unwrap();
        let carrier = env!("CARGO_BIN_EXE_atto-proxy").into();
        Front {
            process: start(FRONT, &[carrier, dir.into(), program("ATTO_FRONT")]),
            asked: 0,
            heard: Default::default(),
        }
    }
}

/// Ask until the actor answers, and return its total.
fn ask_total(front: &mut Front, caller: &str) -> u64 {
    let end = Instant::now() + Duration::from_secs(60);
    loop {
        if let Some(total) = total(&front.call(caller, "add:0")) {
            return total;
        }
        assert!(Instant::now() < end, "the actor never answers");
        thread::sleep(Duration::from_millis(50));
    }
}

fn setting(name: &str, usual: u64) -> u64 {
    std::env::var(name).map_or(usual, |s| s.parse().unwrap())
}

/// Numbers below a limit. The same seed gives the same numbers.
fn dice(seed: u64) -> impl FnMut(u64) -> u64 {
    println!("seed {seed}");
    let mut random = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    move |limit| {
        random ^= random << 13;
        random ^= random >> 7;
        random ^= random << 17;
        random % limit
    }
}

fn total(outcome: &str) -> Option<u64> {
    let total = outcome.strip_prefix("processed total:")?;
    Some(total.parse().unwrap())
}

#[test]
#[ignore = "needs root on Linux"]
fn a_call_needs_the_cable_between_the_hosts() {
    let mut world = World::new();
    let (_owner, route) = world.place(1, 11);
    let mut front = world.front(PATIENCE_MS);
    front.route("alice", &route);
    let tokens: Vec<_> = (0..12).map(|_| front.ask("alice", "add:1")).collect();
    for (i, token) in tokens.iter().enumerate() {
        assert_eq!(front.outcome(token), format!("processed total:{}", i + 1));
    }
    // Without it nothing arrives. So the calls above did take this way.
    world.network.cable(FRONT, false);
    let outcome = front.call("alice", "add:100");
    assert_eq!(outcome, "unknown", "it was written to an open connection");
    assert_eq!(front.call("alice", "add:100"), "refused unreachable");
    world.network.cable(FRONT, true);
    // The kernel may still deliver the unknown call, once. The refused one never ran.
    let now = ask_total(&mut front, "alice");
    assert!([12, 112].contains(&now), "{now}");
}

#[test]
#[ignore = "needs root on Linux"]
fn an_owner_without_a_cable_is_replaced_on_another_host() {
    let mut world = World::new();
    let (mut first, old) = world.place(1, 11);
    let mut front = world.front(PATIENCE_MS);
    front.route("alice", &old);
    front.route("bob", &old);
    assert_eq!(front.call("alice", "add:1"), "processed total:1");
    assert_eq!(front.call("bob", "add:1"), "processed total:2");

    world.network.cable(1, false);
    let doubt = front.ask("alice", "add:10");
    let behind = front.ask("alice", "add:20");
    // The proxy has to write the first call before it hears of the next owner.
    thread::sleep(Duration::from_millis(500));
    let (_second, new) = world.place(2, 12);
    assert!(new.epoch > old.epoch);
    let begin = Instant::now();
    front.route("alice", &new);
    // The first owner may have run one of them. Only the other may go to the next.
    assert_eq!(front.outcome(&doubt), "unknown");
    assert_eq!(front.outcome(&behind), "processed total:20");
    println!("the next owner answered after {:?}", begin.elapsed());

    // The first one is back, and hears that it was replaced.
    world.network.cable(1, true);
    first.tell(&format!("owner {} 12", new.epoch));
    let end = Instant::now() + Duration::from_secs(60);
    while front.call("bob", "add:0") != "refused unreachable" {
        assert!(Instant::now() < end, "the first owner goes on");
    }
    front.route("alice", &old);
    front.route("bob", &new);
    assert_eq!(front.call("alice", "add:1"), "processed total:21");
    // His proxy had given up. It refuses calls until it has the new connection.
    assert_eq!(ask_total(&mut front, "bob"), 21);
    assert_eq!(front.call("bob", "add:1"), "processed total:22");
}

#[test]
#[ignore = "needs root on Linux"]
fn no_call_runs_twice_while_cables_are_pulled() {
    let mut below = dice(setting("ATTO_CHAOS_SEED", 1));
    let seconds = setting("ATTO_CHAOS_SECONDS", 40);
    let mut world = World::new();
    let (_owner, route) = world.place(1, 11);
    let mut front = world.front(PATIENCE_MS);
    front.route("alice", &route);
    front.route("bob", &route);
    let (mut processed, mut doubt, mut refused, mut cuts) = (0, 0, 0, 0);
    let (mut totals, mut last) = (HashSet::new(), [0; 2]);
    let network = &world.network;
    thread::scope(|scope| {
        let end = Instant::now() + Duration::from_secs(seconds);
        let puller = scope.spawn(move || {
            while Instant::now() < end {
                thread::sleep(Duration::from_millis(200 + below(800)));
                let host = [1, FRONT][below(2) as usize];
                network.cable(host, false);
                // Some are short enough for TCP to hide, and some outlast an answer.
                thread::sleep(Duration::from_millis(below(2 * ANSWER_MS)));
                network.cable(host, true);
                cuts += 1;
            }
            cuts
        });
        while !puller.is_finished() {
            let calls = [0, 1, 0, 1].map(|c| (c, front.ask(["alice", "bob"][c], "add:1")));
            for (caller, token) in calls {
                let outcome = front.outcome(&token);
                if let Some(total) = total(&outcome) {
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
        cuts = puller.join().unwrap();
    });
    let now = ask_total(&mut front, "alice");
    println!("{processed} processed, {doubt} unknown, {refused} refused, {cuts} cables pulled, total {now}");
    assert!(processed > 100 && cuts > 3, "nothing was tested");
    assert!(now >= processed, "a processed call did not run");
    assert!(now <= processed + doubt, "a call ran twice");
}

/// The first owner loses the callers and the journal at once, with a call on the way.
#[test]
#[ignore = "needs root on Linux"]
fn the_journal_carries_the_actor_to_another_host() {
    let mut world = World::with_journal();
    let (mut first, old) = world.place(1, 11);
    let mut front = world.front(6 * PATIENCE_MS);
    front.route("alice", &old);
    front.route("bob", &old);
    assert_eq!(front.call("alice", "add:1"), "processed total:1");
    assert_eq!(front.call("bob", "add:1"), "processed total:2");

    world.network.cable(1, false);
    let doubt = front.ask("alice", "add:10");
    let behind = front.ask("alice", "add:20");
    thread::sleep(Duration::from_millis(500));
    let begin = Instant::now();
    let (_second, new) = world.place(2, 12);
    println!("the next owner was ready after {:?}", begin.elapsed());
    front.route("alice", &new);
    // Without a journal the first one is unknown, and the total starts again.
    assert_eq!(front.outcome(&doubt), "processed total:12");
    assert_eq!(front.outcome(&behind), "processed total:32");

    // Nobody tells the first one. The journal refuses it, so it ends, and bob, who
    // still has the old route, cannot change anything there.
    let late = front.ask("bob", "add:100");
    world.network.cable(1, true);
    let end = Instant::now() + Duration::from_secs(60);
    while first.child.try_wait().unwrap().is_none() {
        assert!(Instant::now() < end, "the first owner goes on");
        thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(ask_total(&mut front, "alice"), 32);
    front.route("bob", &new);
    assert_eq!(front.outcome(&late), "processed total:132");
}

/// Cables of owners, callers and journal nodes are pulled, and the actor moves between
/// two hosts. An owner is never told that it was replaced.
#[test]
#[ignore = "needs root on Linux"]
fn a_moving_actor_runs_no_call_twice() {
    let mut below = dice(setting("ATTO_CHAOS_SEED", 1));
    let seconds = setting("ATTO_CHAOS_SECONDS", 60);
    let mut world = World::with_journal();
    let mut front = world.front(6 * PATIENCE_MS);
    let (routes, news) = channel();
    let (mut processed, mut doubt) = (0, 0);
    let (mut totals, mut last) = (HashSet::new(), [0; 2]);
    let (mut open, mut quiet) = (HashSet::new(), Instant::now());
    let (_owners, moves, cuts) = thread::scope(|scope| {
        let end = Instant::now() + Duration::from_secs(seconds);
        let operator = scope.spawn(move || {
            let (first, route) = world.place(1, 11);
            routes.send(route).unwrap();
            let mut owners = [Some(first), None];
            let (mut moves, mut cuts) = (0, 0);
            while Instant::now() < end {
                let here = moves % 2;
                for _ in 0..below(4) {
                    thread::sleep(Duration::from_millis(200 + below(800)));
                    let journal = JOURNAL.start() + below(5);
                    let host = [here + 1, FRONT, journal][below(3) as usize];
                    world.network.cable(host, false);
                    thread::sleep(Duration::from_millis(below(2 * ANSWER_MS)));
                    world.network.cable(host, true);
                    cuts += 1;
                }
                // The owner vanishes with calls on the way. It lives on until its host
                // is needed again, and tries to save what it has.
                world.network.cable(here + 1, false);
                thread::sleep(Duration::from_millis(below(500)));
                moves += 1;
                let next = moves % 2;
                owners[next as usize] = None;
                let (owner, route) = world.place(next + 1, 11 + moves);
                owners[next as usize] = Some(owner);
                routes.send(route).unwrap();
                world.network.cable(here + 1, true);
            }
            // The network must outlive the calls that are still open.
            ((owners, world), moves, cuts)
        });
        loop {
            // First, so that the last route is not missed.
            let done = operator.is_finished();
            for route in news.try_iter() {
                front.route("alice", &route);
                front.route("bob", &route);
            }
            if done && open.is_empty() {
                break operator.join().unwrap();
            }
            for caller in ["alice", "bob"] {
                let waiting = open.iter().filter(|t: &&String| t.starts_with(caller));
                for _ in waiting.count()..if done { 0 } else { 2 } {
                    open.insert(front.ask(caller, "add:1"));
                }
            }
            let Ok(line) = front.process.lines.recv_timeout(Duration::from_millis(20)) else {
                assert!(quiet.elapsed() < Duration::from_secs(90), "no outcome");
                continue;
            };
            quiet = Instant::now();
            let at = line.match_indices(' ').nth(1).unwrap().0;
            let (token, outcome) = (&line[..at], &line[at + 1..]);
            assert!(open.remove(token), "nobody waits for {line}");
            if outcome == "unknown" {
                doubt += 1;
                continue;
            }
            let total = total(outcome).unwrap_or_else(|| panic!("{line}"));
            let caller = usize::from(token.starts_with("bob"));
            assert!(totals.insert(total), "a call ran twice: {line}");
            assert!(total > last[caller], "out of order: {line}");
            last[caller] = total;
            processed += 1;
        }
    });
    let now = ask_total(&mut front, "alice");
    println!(
        "{processed} processed, {doubt} unknown, {moves} moves, {cuts} cables pulled, total {now}"
    );
    assert!(processed > 100 && moves > 3, "nothing was tested");
    assert!(now >= processed, "a processed call did not run");
    assert!(now <= processed + doubt, "a call ran twice");
}
