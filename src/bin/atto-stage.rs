//! `atto-stage DIRECTORY PROGRAM [ARGUMENT...]`
//!
//! Process B: runs a program with the real actor and hands it the calls of remote
//! proxies. `guests/README.md` describes the lines.
use atto_theatre::remote::*;
use atto_transport::Listener;
use atto_wire::{Frame, Kind};
use std::collections::HashMap;
use std::io::{self, BufReader, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{channel, sync_channel, Receiver, SyncSender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

/// Open connections, including those that have not shown who they are yet.
const CONNECTIONS: usize = 64;

/// The longest line that `atto-eventlog-owner` accepts.
const MAX_LINE: usize = 128;

/// The connection that waits for the answer to a sender's call.
struct Waiter {
    session: u64,
    call: Frame,
    answer: SyncSender<Frame>,
    socket: TcpStream,
}

struct Stage {
    listener: Listener,
    actor: u64,
    /// The senders that may use each peer's certificate.
    senders: Vec<Vec<u64>>,
    /// How long a connection may go without a call, and a call without an answer.
    idle: Duration,
    program: Program,
    /// The stream of the actor, if PROGRAM is `atto-eventlog-owner` with the actor's
    /// program. That process reads `STREAM ID WORDS...` and answers each line once.
    journal: Option<String>,
    waiting: Mutex<HashMap<u64, Waiter>>,
    connections: AtomicUsize,
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [dir, command @ ..] = &args[..] else {
        stop("usage: atto-stage DIRECTORY PROGRAM...")
    };
    let config = Config(Path::new(dir));
    let one = |name: &str| match &config.lines(name)[..] {
        [line] if line.len() == 1 => line[0].clone(),
        _ => stop(name),
    };
    let id = |text: &String| number(text).unwrap_or_else(|| stop("not an ID"));
    let (mut peers, mut senders) = (vec![], vec![]);
    for line in config.lines("peer") {
        let [certificate, names @ ..] = &line[..] else {
            stop("peer CERTIFICATE SENDER...")
        };
        senders.push(names.iter().map(id).collect());
        peers.push((senders.len() as u64, config.file(certificate)));
    }
    let [ca, cert, key] = ["ca.der", "cert.der", "key.der"].map(|name| config.file(name));
    let listener = Listener::with_peers(ca, cert, key, peers);
    let (address, actor, idle) = (one("listen"), id(&one("actor")), id(&one("idle_ms")));
    let (program, mut child, output) = Program::start(command);
    let stage = Arc::new(Stage {
        listener: listener.unwrap_or_else(|e| stop(&e.to_string())),
        actor,
        senders,
        idle: Duration::from_millis(idle),
        program,
        journal: (!config.lines("journal").is_empty()).then(|| one("journal")),
        waiting: Mutex::default(),
        connections: AtomicUsize::new(0),
    });
    let reader = stage.clone();
    let (opened, open) = channel();
    if stage.journal.is_none() {
        opened.send(()).unwrap();
    }
    thread::spawn(move || {
        for line in lines(BufReader::new(output)).filter(|l| !l.is_empty()) {
            let Some(stream) = &reader.journal else {
                if reader.answer(&line).is_none() {
                    stop(&format!("the program said {line}"));
                }
                continue;
            };
            let words: Vec<&str> = line.splitn(4, ' ').collect();
            let understood = match words[..] {
                ["open", name, _] if name == stream => opened.send(()).ok(),
                ["waiting" | "restored", ..] => Some(()),
                // No answer. The proxy asks again.
                [name, _, "none" | "busy"] if name == stream => Some(()),
                [name, call, kind, text] if name == stream => {
                    reader.answer(&format!("{kind} {} {text}", call.replace('-', " ")))
                }
                _ => None,
            };
            if understood.is_none() {
                stop(&format!("the program said {line}"));
            }
        }
        std::process::exit(child.wait().ok().and_then(|s| s.code()).unwrap_or(1));
    });
    let mut grant = None;
    for line in lines(io::stdin().lock()) {
        let words: Vec<&str> = line.split(' ').collect();
        let (["owner", epoch, incarnation], true) =
            (&words[..], words[1..].iter().all(|w| number(w).is_some()))
        else {
            print(format_args!("unreadable {line}"));
            continue;
        };
        let offered = (number(epoch).unwrap(), number(incarnation).unwrap());
        if let Some((current, owner)) = grant {
            if offered.0 < current || offered == (current, owner) {
                continue;
            }
            if offered.0 == current {
                stop("two owners for one epoch");
            }
        } else {
            // In a journal: now it has every event, and the last owner can add no more.
            let _ = open.recv();
        }
        match &stage.journal {
            Some(stream) => stage
                .program
                .tell(format_args!("{stream} owner owner {epoch} {incarnation}")),
            None => stage
                .program
                .tell(format_args!("owner {epoch} {incarnation}")),
        }
        if grant.is_some() && stage.journal.is_some() {
            // Hand over. Otherwise the next owner waits until this one is silent.
            stage.program.finish();
        }
        if grant.is_none() {
            // Not earlier: a call must never come before the epoch that it is
            // checked against.
            grant = Some(offered);
            let socket = TcpListener::bind(&address).unwrap_or_else(|e| stop(&e.to_string()));
            print(format_args!("listening {}", socket.local_addr().unwrap()));
            let stage = stage.clone();
            thread::spawn(move || stage.listen(&socket, offered));
        }
    }
    // Nobody can tell this process about a newer owner any more, so it must not go on.
    std::process::exit(0);
}

impl Stage {
    fn listen(self: Arc<Self>, socket: &TcpListener, grant: (u64, u64)) {
        loop {
            let Ok((stream, _)) = socket.accept() else {
                thread::sleep(Duration::from_millis(50));
                continue;
            };
            if self.connections.fetch_add(1, Ordering::SeqCst) >= CONNECTIONS {
                self.connections.fetch_sub(1, Ordering::SeqCst);
                continue;
            }
            let stage = self.clone();
            thread::spawn(move || {
                // Every way out closes the connection. The proxy then resends.
                let _ = stage.serve(stream, grant);
                stage.connections.fetch_sub(1, Ordering::SeqCst);
            });
        }
    }

    fn serve(&self, stream: TcpStream, grant: (u64, u64)) -> Option<()> {
        let (peer, mut io) = self.listener.identify(stream).ok()?;
        let senders = &self.senders[peer as usize - 1];
        io.sock.set_read_timeout(Some(self.idle)).ok()?;
        loop {
            let call = Frame::read(&mut io).ok()?;
            let (session, body) = self
                .read(&call)
                .filter(|_| senders.contains(&call.sender))?;
            // Return a misrouted call before it can displace another
            // connection. The actor still checks for later handoffs.
            if (call.epoch, call.incarnation) != grant {
                let stale = Frame {
                    kind: Kind::Stale,
                    payload: vec![],
                    ..call
                };
                stale.write(&mut io).ok()?;
                io.flush().ok()?;
                continue;
            }
            let answer = self.wait(session, &call, io.sock.try_clone().ok()?)?;
            let Frame {
                sender,
                epoch,
                incarnation,
                correlation,
                ..
            } = call;
            match &self.journal {
                None => self.program.tell(format_args!(
                    "deliver {sender} {session} {epoch} {incarnation} {correlation} {body}"
                )),
                Some(stream) => {
                    let id = format!("{sender}-{session}-{correlation}");
                    let line = format!("{stream} {id} deliver {epoch} {incarnation} {body}");
                    if line.len() <= MAX_LINE {
                        self.program.tell(format_args!("{line}"));
                    } else {
                        // Nobody runs it, whatever the epoch is.
                        self.answer(&format!("refused {sender} {session} {correlation} long"))?;
                    }
                }
            }
            let mut bytes = vec![];
            answer
                .recv_timeout(self.idle)
                .ok()?
                .write(&mut bytes)
                .ok()?;
            io.write_all(&bytes).and_then(|()| io.flush()).ok()?;
        }
    }

    /// The session and the body of a call to this actor.
    fn read(&self, call: &Frame) -> Option<(u64, String)> {
        let (session, body) = call.payload.split_first_chunk()?;
        let session = u64::from_be_bytes(*session);
        let body = String::from_utf8(body.to_vec()).ok().filter(|b| word(b))?;
        let numbers = [session, call.correlation, call.epoch, call.incarnation];
        let ours = (call.kind, call.schema, call.actor) == (Kind::Send, CALL, self.actor);
        (ours && numbers.into_iter().all(readable)).then_some((session, body))
    }

    /// A sender has one call at a time, so its newest connection replaces the last.
    fn wait(&self, session: u64, call: &Frame, socket: TcpStream) -> Option<Receiver<Frame>> {
        let (answer, receiver) = sync_channel(1);
        let waiter = Waiter {
            session,
            call: call.clone(),
            answer,
            socket,
        };
        let mut waiting = self.waiting.lock().unwrap();
        // A late call cannot replace a newer waiter. An exact retry can
        // inherit an answer only if it carries the same request.
        if waiting.get(&call.sender).is_some_and(|w| {
            let before = (w.session, w.call.correlation);
            let incoming = (session, call.correlation);
            before > incoming || (before == incoming && w.call != *call)
        }) {
            return None;
        }
        if let Some(old) = waiting.insert(call.sender, waiter) {
            let same = old.socket.peer_addr().ok() == waiting[&call.sender].socket.peer_addr().ok();
            if !same {
                let _ = old.socket.shutdown(Shutdown::Both);
            }
        }
        Some(receiver)
    }

    /// Pass on `KIND SENDER SESSION ID TEXT`. Without a connection that waits for it
    /// the answer is dropped: the actor repeats it when the proxy asks again.
    fn answer(&self, line: &str) -> Option<()> {
        let [kind, sender, session, id, text] = line.split(' ').collect::<Vec<_>>()[..] else {
            return None;
        };
        let (sender, session, id) = (number(sender)?, number(session)?, number(id)?);
        let tag = match kind {
            "processed" => Some(PROCESSED),
            "refused" => Some(REFUSED),
            "returned" => None,
            _ => return None,
        };
        if !word(text) {
            return None;
        }
        let mut waiting = self.waiting.lock().unwrap();
        let Some(waiter) = waiting.get_mut(&sender) else {
            return Some(());
        };
        let call = &waiter.call;
        let asked = waiter.session == session && call.correlation == id;
        if !asked || (tag.is_none() && text != call.epoch.to_string()) {
            return Some(());
        }
        let frame = match tag {
            None => Frame {
                kind: Kind::Stale,
                payload: vec![],
                ..call.clone()
            },
            Some(tag) => Frame {
                schema: ANSWER,
                sender: call.actor,
                actor: call.sender,
                payload: [&[tag], text.as_bytes()].concat(),
                ..call.clone()
            },
        };
        // Full if the actor already answered this call once. That is enough.
        let _ = waiter.answer.try_send(frame);
        Some(())
    }
}
