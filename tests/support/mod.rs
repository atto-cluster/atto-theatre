//! Processes, routes, certificates and a network that can fail.
#![allow(dead_code)]
use atto_consensus::{Result, Voter};
use atto_replication::{grant, Directory};
use atto_theatre::remote::Route;
use rcgen::{BasicConstraints, Certificate, CertificateParams, DnType, IsCa, KeyPair};
use std::collections::HashMap;
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::mpsc::{channel, Receiver};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

pub const ACTOR: u64 = 3;
pub const ANSWER_MS: u64 = 2000;
pub const PATIENCE_MS: u64 = 5000;

/// The cluster's view, and the certificates of its members.
pub struct World {
    pub dir: tempfile::TempDir,
    pub ca: (Certificate, KeyPair),
    pub group: Vec<Voter>,
    pub view: Directory,
}

impl World {
    pub fn new() -> Self {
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
    pub fn member(&self, member: &str, name: &str) -> String {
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
    pub fn place(&mut self, node: u64, incarnation: u64) -> (Stage, u64) {
        self.place_program(node, incarnation, "", &[program("ATTO_STAGE")])
    }

    /// The same with more lines of `carrier.conf` and another program.
    pub fn place_program(
        &mut self,
        node: u64,
        incarnation: u64,
        lines: &str,
        program: &[String],
    ) -> (Stage, u64) {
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
        let conf = format!(
            "listen 127.0.0.1:0\nactor {ACTOR}\nidle_ms 30000\npeer front.der 1 2\n{lines}"
        );
        fs::write(format!("{dir}/carrier.conf"), conf).unwrap();
        let mut process = Process::start(env!("CARGO_BIN_EXE_atto-stage"), &dir, program);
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

    pub fn route(&self, stage: &Stage, address: SocketAddr) -> Option<Route> {
        let ready = (stage.node, stage.incarnation);
        Route::committed(&self.view, ACTOR, ready, address, "localhost")
    }

    pub fn front(&self, member: &str, senders: [u64; 2]) -> Front {
        self.patient_front(member, senders, PATIENCE_MS)
    }

    pub fn patient_front(&self, member: &str, senders: [u64; 2], patience: u64) -> Front {
        let dir = self.dir.path().join(member);
        let [alice, bob] = senders;
        let conf = format!(
            "answer_ms {ANSWER_MS}\npatience_ms {patience}\n\
             proxy alice {alice} {ACTOR}\nproxy bob {bob} {ACTOR}\n"
        );
        fs::write(dir.join("carrier.conf"), conf).unwrap();
        let dir = dir.to_str().unwrap();
        let process = Process::start(
            env!("CARGO_BIN_EXE_atto-proxy"),
            dir,
            &[program("ATTO_FRONT")],
        );
        Front {
            process,
            asked: 0,
            heard: HashMap::new(),
        }
    }

    /// An owner on node 1, and callers that know the way to it.
    pub fn usual(&mut self) -> (Stage, Front) {
        let (stage, _) = self.place(1, 11);
        let mut front = self.front("front", [1, 2]);
        front.route("alice", &self.route(&stage, stage.address).unwrap());
        front.route("bob", &self.route(&stage, stage.address).unwrap());
        (stage, front)
    }
}

pub fn pump(group: &mut [Voter]) -> Result<()> {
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

pub struct Process {
    pub child: Child,
    pub input: ChildStdin,
    pub lines: Receiver<String>,
}

impl Process {
    pub fn start(carrier: &str, dir: &str, program: &[String]) -> Self {
        let mut command = Command::new(carrier);
        command.arg(dir).args(program);
        Self::spawn(command)
    }

    /// In a process group of its own, with every process that it starts.
    pub fn spawn(mut command: Command) -> Self {
        command.stdin(Stdio::piped()).stdout(Stdio::piped());
        command.process_group(0);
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

    pub fn tell(&mut self, line: &str) {
        self.input
            .write_all(format!("{line}\n").as_bytes())
            .unwrap();
    }

    /// To this process only.
    pub fn signal(&self, name: &str) {
        assert!(kill(name, &self.child.id().to_string()));
    }

    /// Also to the processes that it started.
    pub fn signal_all(&self, name: &str) {
        assert!(kill(name, &format!("-{}", self.child.id())));
    }
}

fn kill(signal: &str, target: &str) -> bool {
    let mut command = Command::new("kill");
    command.args([signal, "--", target]).stderr(Stdio::null());
    command.status().unwrap().success()
}

impl Drop for Process {
    fn drop(&mut self) {
        // False if they have all ended.
        let _ = kill("-KILL", &format!("-{}", self.child.id()));
        let _ = self.child.wait();
    }
}

/// The program that an environment variable names.
pub fn program(variable: &str) -> String {
    let program = std::env::var(variable).expect(variable);
    assert!(Path::new(&program).exists(), "{program}");
    program
}

pub struct Stage {
    pub process: Process,
    pub address: SocketAddr,
    pub node: u64,
    pub incarnation: u64,
}

pub struct Front {
    pub process: Process,
    pub asked: u64,
    pub heard: HashMap<String, String>,
}

impl Front {
    pub fn route(&mut self, proxy: &str, route: &Route) {
        self.process.tell(&format!("route {proxy} {route}"));
    }

    pub fn ask(&mut self, caller: &str, body: &str) -> String {
        self.asked += 1;
        let token = format!("{caller} t{}", self.asked);
        self.process.tell(&format!("ask {token} {body}"));
        token
    }

    /// What the caller learnt. Each call has exactly one outcome.
    pub fn outcome(&mut self, token: &str) -> String {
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

    pub fn call(&mut self, caller: &str, body: &str) -> String {
        let token = self.ask(caller, body);
        self.outcome(&token)
    }

    /// Ask for the total until it is `total`. It proves that a call has run.
    pub fn until(&mut self, caller: &str, total: u64) {
        let end = Instant::now() + Duration::from_secs(60);
        while self.call(caller, "add:0") != format!("processed total:{total}") {
            assert!(Instant::now() < end, "never {total}");
            thread::sleep(Duration::from_millis(10));
        }
    }
}

pub const PASS: u8 = 0;
/// Keep the answers.
pub const HOLD: u8 = 1;
/// Lose the next answer and the connection with it.
pub const LOSE: u8 = 2;

/// A network between the two processes that can fail.
pub struct Relay {
    pub address: SocketAddr,
    pub answers: Arc<AtomicU8>,
    pub open: Arc<Mutex<Vec<TcpStream>>>,
}

impl Relay {
    pub fn new(target: SocketAddr) -> Self {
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

    pub fn cut(&self) {
        for socket in self.open.lock().unwrap().drain(..) {
            let _ = socket.shutdown(Shutdown::Both);
        }
    }
}

pub fn carry(mut from: TcpStream, mut to: TcpStream, rule: &AtomicU8) {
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
