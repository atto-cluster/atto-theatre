//! `atto-proxy DIRECTORY PROGRAM [ARGUMENT...]`
//!
//! Process A: runs a program with proxy actors and connects each of them to the
//! remote actor that it stands for. `guests/README.md` describes the lines.
use atto_theatre::remote::*;
use atto_transport::{connect, proxy::Identity};
use atto_wire::{Frame, Kind};
use rustls::{ClientConnection, StreamOwned};
use std::collections::HashMap;
use std::io::{self, BufReader, ErrorKind, Read, Write};
use std::net::{Shutdown, TcpStream};
use std::path::Path;
use std::sync::mpsc::{channel, Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

type Session = StreamOwned<ClientConnection, TcpStream>;

/// Calls of one caller that the program may have at once. Its mailboxes hold many
/// more, and an actor whose message does not fit would fail.
const WAITING: usize = 64;

/// How often an idle connection is checked, and the shortest pause between tries.
const TICK: Duration = Duration::from_millis(20);

enum Event {
    Route(Route),
    /// The program wrote a call: its number, the owner it is for, and the body.
    Send(u64, (u64, u64), String),
}

/// What became of one write.
enum Outcome {
    Answer(u8, String),
    /// The receiver is not the owner, and did not run the call.
    TurnedAway,
    Unwritten,
    /// Nobody can tell.
    Lost,
}

struct Link {
    name: String,
    sender: u64,
    actor: u64,
    session: u64,
    identity: Identity,
    /// How long to wait for an answer, and for a connection.
    answer: Duration,
    patience: Duration,
    program: Arc<Program>,
    /// The open connection, so that a newer route can cut it while a call waits.
    open: Arc<Mutex<Option<TcpStream>>>,
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [dir, command @ ..] = &args[..] else {
        stop("usage: atto-proxy DIRECTORY PROGRAM...")
    };
    let config = Config(Path::new(dir));
    let (program, mut child, output) = Program::start(command);
    let program = Arc::new(program);
    // Later than that of any earlier run, unless the clock went back. Then the
    // receiver does not listen, and callers get `unknown`.
    let session = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let wait = |name| match &config.lines(name)[..] {
        [one] => Duration::from_millis(number(&one[0]).unwrap_or_else(|| stop(name))),
        _ => stop(name),
    };
    let mut links = HashMap::new();
    for line in config.lines("proxy") {
        let [name, sender, actor] = &line[..] else {
            stop("proxy NAME SENDER ACTOR")
        };
        let id = |text| number(text).unwrap_or_else(|| stop("not an ID"));
        let (tx, rx) = channel();
        let open = Arc::new(Mutex::new(None));
        let link = Link {
            name: name.clone(),
            sender: id(sender),
            actor: id(actor),
            session,
            identity: Identity {
                ca: config.file("ca.der"),
                leaf: config.file("cert.der"),
                key: config.file("key.der"),
            },
            answer: wait("answer_ms"),
            patience: wait("patience_ms"),
            program: program.clone(),
            open: open.clone(),
        };
        links.insert(name.clone(), (tx, open));
        thread::spawn(move || link.run(&rx));
    }
    let writers: HashMap<_, _> = links
        .iter()
        .map(|(n, (tx, _))| (n.clone(), tx.clone()))
        .collect();
    let asked: Arc<Mutex<HashMap<String, usize>>> = Arc::default();
    let answered = asked.clone();
    thread::spawn(move || {
        for line in lines(BufReader::new(output)) {
            if let Some(said) = line.strip_prefix("said ") {
                let caller = said.split(' ').next().unwrap();
                if let Some(waiting) = answered.lock().unwrap().get_mut(caller) {
                    *waiting = waiting.saturating_sub(1);
                }
                print(format_args!("{said}"));
            } else if !send(&line, &writers) {
                stop(&format!("the program said {line}"));
            }
        }
        // It has answered everything that it could.
        std::process::exit(child.wait().ok().and_then(|s| s.code()).unwrap_or(1));
    });
    // Routes can arrive out of order. An older one changes nothing.
    let mut newest: HashMap<String, u64> = HashMap::new();
    for line in lines(io::stdin().lock()) {
        let words: Vec<&str> = line.splitn(3, ' ').collect();
        let known = words.get(1).and_then(|name| links.get(*name));
        match (&words[..], known) {
            (["ask", name, rest], Some(_)) if ask(rest) => {
                let full = {
                    let mut asked = asked.lock().unwrap();
                    let waiting = asked.entry(name.to_string()).or_insert(0);
                    let full = *waiting == WAITING;
                    *waiting += usize::from(!full);
                    full
                };
                match full {
                    true => {
                        let token = rest.split(' ').next().unwrap();
                        print(format_args!("{name} {token} refused full"))
                    }
                    false => program.tell(format_args!("ask {name} {rest}")),
                }
            }
            (["route", name, route], Some((tx, open))) if route.parse::<Route>().is_ok() => {
                let route: Route = route.parse().unwrap();
                let newest = newest.entry(name.to_string()).or_insert(0);
                if route.epoch <= *newest {
                    continue;
                }
                *newest = route.epoch;
                let _ = tx.send(Event::Route(route));
                // A call that waits on the old route has to hear of it.
                if let Some(old) = open.lock().unwrap().take() {
                    let _ = old.shutdown(Shutdown::Both);
                }
            }
            _ => print(format_args!("unreadable {line}")),
        }
    }
    // Nobody can read an answer any more.
    std::process::exit(0);
}

fn ask(rest: &str) -> bool {
    matches!(rest.split(' ').collect::<Vec<_>>()[..], [token, body] if word(token) && word(body))
}

fn send(line: &str, links: &HashMap<String, Sender<Event>>) -> bool {
    let ["send", name, id, epoch, incarnation, body] = line.split(' ').collect::<Vec<_>>()[..]
    else {
        return false;
    };
    let (Some(link), Some(id), Some(epoch), Some(incarnation)) = (
        links.get(name),
        number(id),
        number(epoch),
        number(incarnation),
    ) else {
        return false;
    };
    link.send(Event::Send(id, (epoch, incarnation), body.into()))
        .is_ok()
}

impl Link {
    fn run(&self, events: &Receiver<Event>) {
        let mut route: Option<Route> = None;
        let mut io: Option<Session> = None;
        // Since when the actor cannot be reached, and whether the program knows.
        let (mut trouble, mut told) = (Some(Instant::now()), false);
        // The owner answers, but says that it is not the owner.
        let mut turned_away = false;
        let (mut next_try, mut pause) = (Instant::now(), TICK);
        loop {
            match events.recv_timeout(TICK) {
                Ok(Event::Route(new)) => {
                    route = Some(new);
                    if io.take().is_some() {
                        self.tell("down");
                    }
                    (trouble, turned_away) = (trouble.or(Some(Instant::now())), false);
                    (next_try, pause) = (Instant::now(), TICK);
                }
                Ok(Event::Send(id, to, body)) => {
                    let current = route.as_ref().map(|r| (r.epoch, r.incarnation)) == Some(to);
                    let usable = current && io.as_mut().is_some_and(alive);
                    let outcome = match io.as_mut().filter(|_| usable) {
                        Some(io) => self.exchange(io, id, to, &body),
                        None => Outcome::Unwritten,
                    };
                    let (name, program) = (&self.name, &self.program);
                    match &outcome {
                        Outcome::Answer(tag, text) => {
                            let kind = if *tag == PROCESSED {
                                "processed"
                            } else {
                                "refused"
                            };
                            program.tell(format_args!("{kind} {name} {id} {text}"));
                            (trouble, turned_away, pause) = (None, false, TICK);
                            continue;
                        }
                        Outcome::Lost => self.tell("down"),
                        _ => program.tell(format_args!("returned {name} {id}")),
                    }
                    io = None;
                    turned_away |= matches!(outcome, Outcome::TurnedAway);
                    trouble = trouble.or(Some(Instant::now()));
                    next_try = Instant::now() + pause;
                }
                // Connect only when no event waits. A call for the last connection
                // would otherwise come back after the news of the next one.
                Err(RecvTimeoutError::Timeout) => {
                    if io.as_mut().is_some_and(|io| !alive(io)) {
                        io = None;
                        trouble = trouble.or(Some(Instant::now()));
                        self.tell("down");
                    }
                    let due = io.is_none() && Instant::now() >= next_try;
                    if let Some(route) = route.as_ref().filter(|_| due) {
                        io = self.open(route);
                        if io.is_some() {
                            told = false;
                            trouble = trouble.filter(|_| turned_away);
                            let (epoch, incarnation) = (route.epoch, route.incarnation);
                            self.program
                                .tell(format_args!("up {} {epoch} {incarnation}", self.name));
                        } else {
                            pause = (pause * 2).min(self.patience / 4).max(TICK);
                            next_try = Instant::now() + pause;
                        }
                    }
                }
                Err(RecvTimeoutError::Disconnected) => return,
            }
            let long = trouble.is_some_and(|since| since.elapsed() > self.patience);
            if io.is_none() && !told && long {
                told = true;
                self.tell("giveup");
            }
        }
    }

    fn tell(&self, news: &str) {
        self.program.tell(format_args!("{news} {}", self.name));
    }

    fn open(&self, route: &Route) -> Option<Session> {
        let Identity { ca, leaf, key } = &self.identity;
        let io = connect(
            route.address,
            route.name.clone(),
            ca.clone(),
            leaf.clone(),
            key.clone(),
        );
        let io = io.ok()?;
        io.sock.set_read_timeout(Some(self.answer)).ok()?;
        *self.open.lock().unwrap() = Some(io.sock.try_clone().ok()?);
        Some(io)
    }

    fn exchange(
        &self,
        io: &mut Session,
        id: u64,
        (epoch, incarnation): (u64, u64),
        body: &str,
    ) -> Outcome {
        let mut payload = self.session.to_be_bytes().to_vec();
        payload.extend(body.as_bytes());
        let call = Frame {
            kind: Kind::Send,
            schema: CALL,
            sender: self.sender,
            actor: self.actor,
            correlation: id,
            incarnation,
            epoch,
            payload,
        };
        // One write, so that a broken connection cannot leave half a header.
        let mut bytes = vec![];
        if call.write(&mut bytes).is_err() {
            return Outcome::Unwritten;
        }
        if io.write_all(&bytes).and_then(|()| io.flush()).is_err() {
            return Outcome::Lost;
        }
        match Frame::read(io) {
            Ok(frame) if returns(&call, &frame) => Outcome::TurnedAway,
            Ok(frame) => match answer_to(&call, &frame) {
                Some((tag, text)) => Outcome::Answer(tag, text),
                None => Outcome::Lost,
            },
            Err(_) => Outcome::Lost,
        }
    }
}

/// Whether the other side still holds this idle connection, as far as one can see.
fn alive(io: &mut Session) -> bool {
    if io.sock.set_nonblocking(true).is_err() {
        return false;
    }
    let open = loop {
        match io.conn.read_tls(&mut io.sock as &mut dyn Read) {
            Ok(0) => break false,
            // Nobody sends anything between two calls except TLS itself.
            Ok(_) => match io.conn.process_new_packets() {
                Ok(state) if state.plaintext_bytes_to_read() == 0 && !state.peer_has_closed() => {}
                _ => break false,
            },
            Err(e) if e.kind() == ErrorKind::Interrupted => {}
            Err(e) => break e.kind() == ErrorKind::WouldBlock,
        }
    };
    io.sock.set_nonblocking(false).is_ok() && open
}
