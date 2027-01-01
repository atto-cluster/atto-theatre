//! Proxy actors and the actor that they stand for, in separate processes: compiled
//! Atto programs, carried over mutual TLS. Five Raft voters decide who owns the
//! actor, and only the committed directory makes a route.
//! ATTO_FRONT and ATTO_STAGE name the programs. ATTO_CHAOS_SECONDS is the length of
//! the last test, 10 unless set.
use atto_consensus::{Result, Voter};
use atto_replication::{grant, Directory};
use atto_theatre::remote::Route;
use rcgen::{BasicConstraints, Certificate, CertificateParams, DnType, IsCa, KeyPair};
use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::mpsc::{channel, Receiver};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

const ACTOR: u64 = 3;
const ANSWER_MS: u64 = 2000;
const PATIENCE_MS: u64 = 5000;

/// The cluster's view, and the certificates of its members.
struct World {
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
        let voter = |i| Voter::open(i, &dir.path().join(format!("raft-{i}")));
        let mut group = (1..=5).map(voter).collect::<Result<Vec<_>>>().unwrap();
        group[0].campaign().unwrap();
        pump(&mut group).unwrap();
        let world = Self {
            dir,
            ca,
            group,
            view: Directory::default(),
        };
        world.member("front", "front.local");
        world.member("stranger", "front.local");
        world
    }

    /// A directory with the certificate and key of one member.
    fn member(&self, member: &str, name: &str) -> String {
        let key = KeyPair::generate().unwrap();
        let mut p = CertificateParams::new(vec![name.to_string()]).unwrap();
        p.distinguished_name.push(DnType::CommonName, name);
        let cert = p.signed_by(&key, &self.ca.0, &self.ca.1).unwrap();
        let dir = self.dir.path().join(member);
        fs::create_dir(&dir).unwrap();
        fs::write(dir.join("ca.der"), self.ca.0.der()).unwrap();
        fs::write(dir.join("cert.der"), cert.der()).unwrap();
        fs::write(dir.join("key.der"), key.serialize_der()).unwrap();
        dir.to_str().unwrap().into()
    }

    /// Commit a new owner of the actor, start it, and say what epoch it has.
    fn place(&mut self, node: u64, incarnation: u64) -> (Stage, u64) {
        grant(&mut self.group[0], ACTOR, node, incarnation).unwrap();
        pump(&mut self.group).unwrap();
        self.view.catch_up(&self.group[4]).unwrap();
        let (owner, current, epoch) = self.view.lookup(ACTOR).unwrap();
        assert_eq!((owner, current), (node, incarnation));
        let dir = self.member(&format!("node-{node}"), "localhost");
        fs::copy(
            self.dir.path().join("front/cert.der"),
            format!("{dir}/front.der"),
        )
        .unwrap();
        let conf =
            format!("listen 127.0.0.1:0\nactor {ACTOR}\nidle_ms 30000\npeer front.der 1 2\n");
        fs::write(format!("{dir}/carrier.conf"), conf).unwrap();
        let mut process = Process::start(env!("CARGO_BIN_EXE_atto-stage"), &dir, "ATTO_STAGE");
        process.tell(&format!("owner {epoch} {incarnation}"));
        let line = process.lines.recv_timeout(Duration::from_secs(60)).unwrap();
        let address = line.strip_prefix("listening ").unwrap().parse().unwrap();
        (
            Stage {
                process,
                address,
                node,
                incarnation,
            },
            epoch,
        )
    }

    fn route(&self, stage: &Stage, address: SocketAddr) -> Option<Route> {
        let ready = (stage.node, stage.incarnation);
        Route::committed(&self.view, ACTOR, ready, address, "localhost")
    }

    fn front(&self, member: &str, senders: [u64; 2]) -> Front {
        let dir = self.dir.path().join(member);
        let [alice, bob] = senders;
        let conf = format!(
            "answer_ms {ANSWER_MS}\npatience_ms {PATIENCE_MS}\n\
             proxy alice {alice} {ACTOR}\nproxy bob {bob} {ACTOR}\n"
        );
        fs::write(dir.join("carrier.conf"), conf).unwrap();
        let dir = dir.to_str().unwrap();
        let process = Process::start(env!("CARGO_BIN_EXE_atto-proxy"), dir, "ATTO_FRONT");
        Front {
            process,
            asked: 0,
            heard: HashMap::new(),
        }
    }

    /// An owner on node 1, and callers that know the way to it.
    fn usual(&mut self) -> (Stage, Front) {
        let (stage, _) = self.place(1, 11);
        let mut front = self.front("front", [1, 2]);
        front.route("alice", &self.route(&stage, stage.address).unwrap());
        front.route("bob", &self.route(&stage, stage.address).unwrap());
        (stage, front)
    }
}

fn pump(group: &mut [Voter]) -> Result<()> {
    for _ in 0..128 {
        let mut traffic = vec![];
        for voter in group.iter_mut() {
            traffic.extend(voter.flush()?);
        }
        if traffic.is_empty() {
            return Ok(());
        }
        for m in traffic {
            group[m.to as usize - 1].step(m.from, m)?;
        }
    }
    Err("replication failed to settle".into())
}

struct Process {
    child: Child,
    input: ChildStdin,
    lines: Receiver<String>,
}

impl Process {
    fn start(carrier: &str, dir: &str, program: &str) -> Self {
        let program = std::env::var(program).expect(program);
        assert!(Path::new(&program).exists(), "{program}");
        let mut command = Command::new(carrier);
        command.args([dir, &program]);
        Self::spawn(command)
    }

    fn spawn(mut command: Command) -> Self {
        command.stdin(Stdio::piped()).stdout(Stdio::piped());
        let mut child = command.spawn().unwrap();
        let (input, output) = (child.stdin.take().unwrap(), child.stdout.take().unwrap());
        let (tx, lines) = channel();
        thread::spawn(move || {
            for line in BufReader::new(output)
                .lines()
                .map_while(std::result::Result::ok)
            {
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
        self.input
            .write_all(format!("{line}\n").as_bytes())
            .unwrap();
    }

    fn signal(&self, name: &str) {
        let id = self.child.id().to_string();
        assert!(Command::new("kill")
            .args([name, &id])
            .status()
            .unwrap()
            .success());
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct Stage {
    process: Process,
    address: SocketAddr,
    node: u64,
    incarnation: u64,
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
        loop {
            if let Some(outcome) = self.heard.get(token) {
                return outcome.clone();
            }
            let line = self
                .process
                .lines
                .recv_timeout(Duration::from_secs(90))
                .unwrap();
            let at = line.match_indices(' ').nth(1).unwrap().0;
            let again = self.heard.insert(line[..at].into(), line[at + 1..].into());
            assert_eq!(again, None, "{line}");
        }
    }

    fn call(&mut self, caller: &str, body: &str) -> String {
        let token = self.ask(caller, body);
        self.outcome(&token)
    }

    /// Ask for the total until it is `total`. It proves that a call has run.
    fn until(&mut self, caller: &str, total: u64) {
        let end = Instant::now() + Duration::from_secs(60);
        while self.call(caller, "add:0") != format!("processed total:{total}") {
            assert!(Instant::now() < end, "never {total}");
            thread::sleep(Duration::from_millis(10));
        }
    }
}

const PASS: u8 = 0;
/// Keep the answers.
const HOLD: u8 = 1;
/// Lose the next answer and the connection with it.
const LOSE: u8 = 2;

/// A network between the two processes that can fail.
struct Relay {
    address: SocketAddr,
    answers: Arc<AtomicU8>,
    open: Arc<Mutex<Vec<TcpStream>>>,
}

impl Relay {
    fn new(target: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let (answers, open) = (Arc::new(AtomicU8::new(PASS)), Arc::new(Mutex::new(vec![])));
        let (rule, sockets) = (answers.clone(), open.clone());
        thread::spawn(move || {
            for near in listener.incoming().map_while(std::result::Result::ok) {
                let Ok(far) = TcpStream::connect(target) else {
                    continue;
                };
                let copy = |s: &TcpStream| s.try_clone().unwrap();
                sockets.lock().unwrap().extend([copy(&near), copy(&far)]);
                let (near2, far2, rule) = (copy(&near), copy(&far), rule.clone());
                thread::spawn(move || carry(near, far, &AtomicU8::new(PASS)));
                thread::spawn(move || carry(far2, near2, &rule));
            }
        });
        Self {
            address,
            answers,
            open,
        }
    }

    fn cut(&self) {
        for socket in self.open.lock().unwrap().drain(..) {
            let _ = socket.shutdown(Shutdown::Both);
        }
    }
}

fn carry(mut from: TcpStream, mut to: TcpStream, rule: &AtomicU8) {
    let mut bytes = [0; 4096];
    while let Ok(n @ 1..) = from.read(&mut bytes) {
        match rule.compare_exchange(LOSE, PASS, Ordering::SeqCst, Ordering::SeqCst) {
            Err(PASS) if to.write_all(&bytes[..n]).is_ok() => {}
            Err(HOLD) => {}
            _ => break,
        }
    }
    let _ = (from.shutdown(Shutdown::Both), to.shutdown(Shutdown::Both));
}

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
