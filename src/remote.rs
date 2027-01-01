//! Carries calls between a proxy actor and the actor it stands for, in another
//! process or on another machine. The actors decide everything about delivery
//! (`guests/`). This module moves frames over mutual TLS and says what happened.
use atto_replication::Directory;
use atto_wire::{Frame, Kind};
use std::fmt;
use std::io::{self, BufRead, Write};
use std::net::SocketAddr;
use std::path::Path;
use std::process::{exit, Child, ChildStdin, ChildStdout, Command, Stdio};
use std::str::FromStr;
use std::sync::Mutex;

/// A call: session (u64), then the body. The session tells two runs of one sender
/// apart, because both number their calls from 1.
pub const CALL: u64 = 0x6174_746f_0001;
/// The answer, from the actor to the sender, under the numbers of the call. One
/// byte, `PROCESSED` or `REFUSED`, then the text.
pub const ANSWER: u64 = 0x6174_746f_0002;
pub const PROCESSED: u8 = 1;
pub const REFUSED: u8 = 2;
/// Longest body or answer. Both are one word of printable ASCII.
pub const MAX_WORD: usize = 1024;

/// Who owns a remote actor, and where.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Route {
    pub epoch: u64,
    pub incarnation: u64,
    pub address: SocketAddr,
    /// The name in the owner's certificate.
    pub name: String,
    /// The owner keeps its calls and answers in a journal that every later owner reads.
    /// A call that may have run can then go to the next owner, which knows. Say so only
    /// if it is true: otherwise a call can run twice.
    pub journal: bool,
}

impl Route {
    /// The route to `actor`, if the committed directory says that `node` owns it as
    /// `incarnation`. Call it when that owner says that it is ready.
    pub fn committed(
        directory: &Directory,
        actor: u64,
        (node, incarnation): (u64, u64),
        address: SocketAddr,
        name: &str,
    ) -> Option<Self> {
        let (owner, current, epoch) = directory.lookup(actor)?;
        ((owner, current) == (node, incarnation) && word(name)).then(|| Self {
            epoch,
            incarnation,
            address,
            name: name.into(),
            journal: false,
        })
    }
}

impl fmt::Display for Route {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let Self {
            epoch,
            incarnation,
            address,
            name,
            ..
        } = self;
        write!(
            f,
            "{epoch} {incarnation} {address} {name} {}",
            self.memory()
        )
    }
}

impl Route {
    /// Where the owner keeps its calls.
    pub fn memory(&self) -> &'static str {
        ["memory", "journal"][usize::from(self.journal)]
    }
}

impl FromStr for Route {
    type Err = ();
    fn from_str(text: &str) -> Result<Self, ()> {
        let [epoch, incarnation, address, name, memory] = text.split(' ').collect::<Vec<_>>()[..]
        else {
            return Err(());
        };
        let route = Self {
            epoch: number(epoch).ok_or(())?,
            incarnation: number(incarnation).ok_or(())?,
            address: address.parse().map_err(|_| ())?,
            name: Some(name).filter(|n| word(n)).ok_or(())?.into(),
            journal: memory == "journal",
        };
        (route.memory() == memory).then_some(route).ok_or(())
    }
}

/// Text that stays one word in a line.
pub fn word(text: &str) -> bool {
    (1..=MAX_WORD).contains(&text.len()) && text.bytes().all(|b| b.is_ascii_graphic())
}

/// A positive number that an actor can read: at most 15 digits, and nothing else.
pub fn number(text: &str) -> Option<u64> {
    let digits = text.len() <= 15 && text.bytes().all(|b| b.is_ascii_digit());
    text.parse().ok().filter(|n| digits && *n > 0)
}

/// The same bound for a number from the network.
pub fn readable(number: u64) -> bool {
    (1..=999_999_999_999_999).contains(&number)
}

/// The text of an answer to `call`, or `None` if it is anything else.
pub fn answer_to(call: &Frame, frame: &Frame) -> Option<(u8, String)> {
    let (tag, text) = frame.payload.split_first()?;
    let expected = Frame {
        kind: Kind::Send,
        schema: ANSWER,
        sender: call.actor,
        actor: call.sender,
        payload: frame.payload.clone(),
        ..call.clone()
    };
    let text = String::from_utf8(text.to_vec()).ok().filter(|t| word(t))?;
    (*frame == expected && [PROCESSED, REFUSED].contains(tag)).then_some((*tag, text))
}

/// Whether `frame` says that the receiver did not run `call`.
pub fn returns(call: &Frame, frame: &Frame) -> bool {
    *frame
        == Frame {
            kind: Kind::Stale,
            payload: vec![],
            ..call.clone()
        }
}

/// The compiled Atto program whose actors this process serves.
pub struct Program(Mutex<Option<ChildStdin>>);

impl Program {
    pub fn start(command: &[String]) -> (Self, Child, ChildStdout) {
        let (program, args) = command.split_first().unwrap_or_else(|| stop("no program"));
        let child = Command::new(program)
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn();
        let mut child = child.unwrap_or_else(|e| stop(&format!("{program}: {e}")));
        let (input, output) = (child.stdin.take().unwrap(), child.stdout.take().unwrap());
        (Self(Mutex::new(Some(input))), child, output)
    }

    /// Without its actors this process has no use, so it ends when they do.
    pub fn tell(&self, line: fmt::Arguments) {
        let line = format!("{line}\n");
        if let Some(input) = self.0.lock().unwrap().as_mut() {
            if input.write_all(line.as_bytes()).is_err() {
                stop("the program no longer reads");
            }
        }
    }

    /// End its input. It answers what it has, and ends. Later lines go nowhere.
    pub fn finish(&self) {
        self.0.lock().unwrap().take();
    }
}

/// `name value...` lines of the file `carrier.conf`, and the files beside it.
pub struct Config<'a>(pub &'a Path);

impl Config<'_> {
    pub fn file(&self, name: &str) -> Vec<u8> {
        let path = self.0.join(name);
        std::fs::read(&path).unwrap_or_else(|e| stop(&format!("{}: {e}", path.display())))
    }

    pub fn lines(&self, name: &str) -> Vec<Vec<String>> {
        let text = String::from_utf8(self.file("carrier.conf"));
        let text = text.unwrap_or_else(|_| stop("carrier.conf is not text"));
        let words = text
            .lines()
            .map(|l| l.split(' ').map(String::from).collect::<Vec<_>>());
        words
            .filter(|w| w[0] == name)
            .map(|w| w[1..].to_vec())
            .collect()
    }
}

pub fn lines(input: impl BufRead) -> impl Iterator<Item = String> {
    input.lines().map_while(Result::ok)
}

pub fn print(line: fmt::Arguments) {
    if writeln!(io::stdout().lock(), "{line}").is_err() {
        exit(1);
    }
}

pub fn stop(why: &str) -> ! {
    eprintln!("stopped: {why}");
    exit(1)
}
