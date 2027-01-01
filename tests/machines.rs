//! Proxy actors on one host and the actor that they stand for on another. On one
//! Linux computer, each host is a network namespace: it has its own address and a
//! cable to a switch, and shares no network with the others. Needs root, and the
//! programs of `guests/` in ATTO_FRONT and ATTO_STAGE:
//!
//! ```sh
//! export CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUNNER="sudo --preserve-env=ATTO_FRONT,ATTO_STAGE"
//! cargo test --features proxies --test machines -- --ignored --test-threads 1 --nocapture
//! ```
//!
//! `tests/proxies.rs` closes connections, which both sides notice at once. When a
//! cable is pulled nobody is told. Packets are lost, and what the kernel still holds
//! can arrive after the proxy has given up that connection and sent the call again.
//!
//! ATTO_CHAOS_SECONDS and ATTO_CHAOS_SEED change the last test.
#![cfg(all(target_os = "linux", feature = "proxies"))]
use atto_consensus::Voter;
use atto_replication::{grant, Directory};
use atto_theatre::remote::Route;
use rcgen::{BasicConstraints, Certificate, CertificateParams, DnType, IsCa, KeyPair};
use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{channel, Receiver};
use std::thread;
use std::time::{Duration, Instant};

const ACTOR: u64 = 3;
/// The host with the proxies. The others are numbered like the nodes on them.
const FRONT: u64 = 9;
const HOSTS: [u64; 3] = [1, 2, FRONT];
const ANSWER_MS: u64 = 2000;
const PATIENCE_MS: u64 = 5000;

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
        for id in HOSTS {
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
        for id in HOSTS {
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

/// A carrier and its program on one host. The test talks to it over pipes, which
/// work without the network, as an operator at its console would.
struct Process {
    child: Child,
    input: ChildStdin,
    lines: Receiver<String>,
}

impl Process {
    fn start(host: u64, carrier: &str, dir: &str, program: &str) -> Self {
        let program = std::env::var(program).expect(program);
        // nsenter becomes the carrier, so killing it kills the carrier.
        let mut child = Command::new("nsenter")
            .arg(format!("--net=/run/netns/stage-{host}"))
            .args([carrier, dir, &program])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let (input, output) = (child.stdin.take().unwrap(), child.stdout.take().unwrap());
        let (tx, lines) = channel();
        thread::spawn(move || {
            for line in BufReader::new(output).lines().map_while(Result::ok) {
                let _ = tx.send(line);
            }
        });
        Self {
            child,
            input,
            lines,
        }
    }

    fn tell(&mut self, line: &str) {
        writeln!(self.input, "{line}").unwrap();
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Five voters that decide who owns the actor, and the hosts. Processes must be
/// dropped before it.
struct World {
    network: Network,
    dir: tempfile::TempDir,
    ca: (Certificate, KeyPair),
    group: Vec<Voter>,
    view: Directory,
}

impl World {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut p = CertificateParams::default();
        p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let key = KeyPair::generate().unwrap();
        let ca = (p.self_signed(&key).unwrap(), key);
        let voter = |i| Voter::open(i, &dir.path().join(format!("raft-{i}"))).unwrap();
        let mut world = Self {
            network: Network::new(),
            group: (1..=5).map(voter).collect(),
            view: Directory::default(),
            dir,
            ca,
        };
        world.group[0].campaign().unwrap();
        world.settle();
        for host in HOSTS {
            world.identity(host);
        }
        world
    }

    fn settle(&mut self) {
        loop {
            let flush = |v: &mut Voter| v.flush().unwrap();
            let traffic: Vec<_> = self.group.iter_mut().flat_map(flush).collect();
            if traffic.is_empty() {
                return;
            }
            for m in traffic {
                self.group[m.to as usize - 1].step(m.from, m).unwrap();
            }
        }
    }

    fn path(&self, host: u64) -> String {
        format!("{}/host-{host}", self.dir.path().display())
    }

    fn identity(&self, host: u64) {
        let (name, dir) = (format!("host-{host}.local"), self.path(host));
        let key = KeyPair::generate().unwrap();
        let mut p = CertificateParams::new(vec![name.clone()]).unwrap();
        p.distinguished_name.push(DnType::CommonName, name);
        let cert = p.signed_by(&key, &self.ca.0, &self.ca.1).unwrap();
        fs::create_dir(&dir).unwrap();
        fs::write(format!("{dir}/ca.der"), self.ca.0.der()).unwrap();
        fs::write(format!("{dir}/cert.der"), cert.der()).unwrap();
        fs::write(format!("{dir}/key.der"), key.serialize_der()).unwrap();
    }

    /// Commit `host` as the owner, start it there, and give the route to it.
    fn place(&mut self, host: u64, incarnation: u64) -> (Process, Route) {
        grant(&mut self.group[0], ACTOR, host, incarnation).unwrap();
        self.settle();
        self.view.catch_up(&self.group[4]).unwrap();
        let (_, _, epoch) = self.view.lookup(ACTOR).unwrap();
        let (dir, address) = (self.path(host), format!("10.78.0.{host}:7000"));
        fs::copy(
            format!("{}/cert.der", self.path(FRONT)),
            format!("{dir}/front.der"),
        )
        .unwrap();
        let conf = format!("listen {address}\nactor {ACTOR}\nidle_ms 30000\npeer front.der 1 2\n");
        fs::write(format!("{dir}/carrier.conf"), conf).unwrap();
        let mut owner = Process::start(host, env!("CARGO_BIN_EXE_atto-stage"), &dir, "ATTO_STAGE");
        owner.tell(&format!("owner {epoch} {incarnation}"));
        let line = owner.lines.recv_timeout(Duration::from_secs(60)).unwrap();
        assert_eq!(line, format!("listening {address}"));
        let name = format!("host-{host}.local");
        let ready = (host, incarnation);
        let route = Route::committed(&self.view, ACTOR, ready, address.parse().unwrap(), &name);
        (owner, route.unwrap())
    }

    fn front(&self) -> Front {
        let dir = self.path(FRONT);
        let conf = format!(
            "answer_ms {ANSWER_MS}\npatience_ms {PATIENCE_MS}\n\
             proxy alice 1 {ACTOR}\nproxy bob 2 {ACTOR}\n"
        );
        fs::write(format!("{dir}/carrier.conf"), conf).unwrap();
        let carrier = env!("CARGO_BIN_EXE_atto-proxy");
        Front {
            process: Process::start(FRONT, carrier, &dir, "ATTO_FRONT"),
            asked: 0,
            heard: HashMap::new(),
        }
    }
}

struct Front {
    process: Process,
    asked: u64,
    heard: HashMap<String, String>,
}

impl Front {
    fn route(&mut self, proxy: &str, route: &Route) {
        self.process.tell(&format!("route {proxy} {route}"));
    }

    fn ask(&mut self, caller: &str, body: &str) -> String {
        self.asked += 1;
        let token = format!("{caller} t{}", self.asked);
        self.process.tell(&format!("ask {token} {body}"));
        token
    }

    /// What the caller learnt. Each call has exactly one outcome.
    fn outcome(&mut self, token: &str) -> String {
        while !self.heard.contains_key(token) {
            let line = self.process.lines.recv_timeout(Duration::from_secs(90));
            let line = line.unwrap_or_else(|e| panic!("no outcome for {token}: {e}"));
            let at = line.match_indices(' ').nth(1).unwrap().0;
            let again = self.heard.insert(line[..at].into(), line[at + 1..].into());
            assert_eq!(again, None, "{line}");
        }
        self.heard[token].clone()
    }

    fn call(&mut self, caller: &str, body: &str) -> String {
        let token = self.ask(caller, body);
        self.outcome(&token)
    }

    /// Ask until the actor answers, and return its total.
    fn total(&mut self, caller: &str) -> u64 {
        let end = Instant::now() + Duration::from_secs(60);
        loop {
            if let Some(total) = total(&self.call(caller, "add:0")) {
                return total;
            }
            assert!(Instant::now() < end, "the actor never answers");
            thread::sleep(Duration::from_millis(50));
        }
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
    let mut front = world.front();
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
    let now = front.total("alice");
    assert!([12, 112].contains(&now), "{now}");
}

#[test]
#[ignore = "needs root on Linux"]
fn an_owner_without_a_cable_is_replaced_on_another_host() {
    let mut world = World::new();
    let (mut first, old) = world.place(1, 11);
    let mut front = world.front();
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
    assert_eq!(front.total("bob"), 21);
    assert_eq!(front.call("bob", "add:1"), "processed total:22");
}

#[test]
#[ignore = "needs root on Linux"]
fn no_call_runs_twice_while_cables_are_pulled() {
    let setting = |name, usual| std::env::var(name).map_or(usual, |s| s.parse().unwrap());
    let seed: u64 = setting("ATTO_CHAOS_SEED", 1);
    let seconds = setting("ATTO_CHAOS_SECONDS", 40);
    println!("seed {seed}");
    let mut world = World::new();
    let (_owner, route) = world.place(1, 11);
    let mut front = world.front();
    front.route("alice", &route);
    front.route("bob", &route);
    let mut random = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    let mut below = move |limit: u64| {
        random ^= random << 13;
        random ^= random >> 7;
        random ^= random << 17;
        random % limit
    };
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
    let now = front.total("alice");
    println!("{processed} processed, {doubt} unknown, {refused} refused, {cuts} cables pulled, total {now}");
    assert!(processed > 100 && cuts > 3, "nothing was tested");
    assert!(now >= processed, "a processed call did not run");
    assert!(now <= processed + doubt, "a call ran twice");
}
