//! `dorradb viz`: the real engine, slowed down to where you can watch it.
//!
//! It runs on the simulated disk, so nothing is stored and the power can be
//! cut. The engine calls the event listener at each step and waits for it, and
//! the listener waits for the next tick. Each page load starts a new database.

use std::collections::VecDeque;
use std::io::{self, BufRead, BufReader, Write};
use std::net::{Ipv4Addr, TcpListener, TcpStream};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use dorradb::vfs::{Crash, Fault, SimFs};
use dorradb::{Db, Event, Item, Options, Outcome, Place, TableContents};

use crate::json_string;

const PAGE: &str = include_str!("../../../viz/index.html");
const MODEL_JS: &str = include_str!("../../../viz/model.js");
const LIVE_JS: &str = include_str!("../../../viz/live.js");
const KEYS: u64 = 200;

/// About 8 entries per memtable and per table, like the model in the page.
fn options() -> Options {
    Options {
        memtable_bytes: 1040,
        block_bytes: 48,
        table_bytes: 128,
        l1_bytes: 1100,
        l0_compact_tables: 4,
        l0_stall_tables: 8,
        ..Options::default()
    }
}

pub fn serve(port: u16) -> io::Result<()> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port))?;
    println!("Open http://{} (Ctrl-C to stop)", listener.local_addr()?);
    let session = Arc::new(Mutex::new(None));
    for stream in listener.incoming() {
        let session = session.clone();
        thread::spawn(move || {
            // The browser going away is not worth reporting.
            let _ = handle(stream?, &session);
            io::Result::Ok(())
        });
    }
    Ok(())
}

type Current = Mutex<Option<Arc<Session>>>;

fn handle(mut stream: TcpStream, current: &Current) -> io::Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    let mut lines = BufReader::new(stream.try_clone()?).lines();
    let request = lines.next().unwrap_or(Ok(String::new()))?;
    let mut local = false;
    for line in lines {
        let line = line?;
        if line.is_empty() {
            break;
        }
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("host")
        {
            let host = value.trim().rsplit_once(':').map_or(value.trim(), |h| h.0);
            local = matches!(host, "localhost" | "127.0.0.1");
        }
    }
    let target = request.split(' ').nth(1).unwrap_or("");
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let query = Query(query);
    if !local {
        // Keeps other websites from reaching this through a DNS trick.
        return respond(&mut stream, "403 Forbidden", "text/plain", "local only");
    }
    match path {
        "/" => {
            let page = PAGE.replacen("<html", "<html data-live", 1);
            return respond(&mut stream, "200 OK", "text/html; charset=utf-8", &page);
        }
        "/model.js" => return respond(&mut stream, "200 OK", "text/javascript", MODEL_JS),
        "/live.js" => return respond(&mut stream, "200 OK", "text/javascript", LIVE_JS),
        "/events" => {
            let (session, events) = Session::start();
            if let Some(old) = current.lock().unwrap().replace(session.clone()) {
                old.end();
            }
            let result = stream_events(&mut stream, events);
            session.end();
            return result;
        }
        _ => {}
    }
    let session = current.lock().unwrap().clone();
    let Some(session) = session else {
        return respond(&mut stream, "409 Conflict", "text/plain", "no session");
    };
    let body = match path {
        "/set" => session.queue(vec![(query.key(), Some(query.text("value")))]),
        "/delete" => session.queue(vec![(query.key(), None)]),
        "/get" => session.explain(&query.key()),
        "/crash" => session.crash(),
        "/play" => session.set_pace(Some(query.number("ms"))),
        "/pause" => session.set_pace(None),
        "/step" => session.tick(1),
        "/skip" => session.tick(query.number("n")),
        "/load" => session.set_load(query.number("n") as usize),
        _ => return respond(&mut stream, "404 Not Found", "text/plain", "not found"),
    };
    respond(&mut stream, "200 OK", "application/json", &body)
}

fn respond(stream: &mut TcpStream, status: &str, kind: &str, body: &str) -> io::Result<()> {
    write!(
        stream,
        "HTTP/1.1 {status}\r\nContent-Type: {kind}\r\nContent-Length: {}\r\n\
         Cache-Control: no-store\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

/// Server-sent events until the browser leaves or the session ends.
fn stream_events(stream: &mut TcpStream, events: Receiver<String>) -> io::Result<()> {
    write!(
        stream,
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\
         Cache-Control: no-store\r\nConnection: close\r\n\r\n"
    )?;
    loop {
        match events.recv_timeout(Duration::from_secs(2)) {
            Ok(event) => write!(stream, "data: {event}\n\n")?,
            // A comment line; fails once the browser is gone.
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => stream.write_all(b":\n\n")?,
            Err(_) => return Ok(()),
        }
    }
}

struct Query<'a>(&'a str);

impl Query<'_> {
    fn text(&self, name: &str) -> String {
        let pairs = self.0.split('&').filter_map(|p| p.split_once('='));
        let value = pairs.filter(|(k, _)| *k == name).map(|(_, v)| v).next();
        percent_decode(value.unwrap_or(""))
    }
    fn number(&self, name: &str) -> u64 {
        self.text(name).parse().unwrap_or(1)
    }
    fn key(&self) -> String {
        format!("{:03}", self.number("key").min(KEYS - 1))
    }
}

fn percent_decode(text: &str) -> String {
    let mut out = Vec::new();
    let mut rest = text.as_bytes();
    while let Some((&b, tail)) = rest.split_first() {
        let hex = tail.get(..2).and_then(|h| std::str::from_utf8(h).ok());
        let code = hex.and_then(|h| u8::from_str_radix(h, 16).ok());
        match (b, code) {
            (b'%', Some(code)) => {
                out.push(code);
                rest = &tail[2..];
                continue;
            }
            (b'+', _) => out.push(b' '),
            _ => out.push(b),
        }
        rest = tail;
    }
    String::from_utf8_lossy(&out).into_owned()
}

type Writes = Vec<(String, Option<String>)>;

struct Session {
    state: Mutex<SessionState>,
    changed: Condvar,
}

struct SessionState {
    ended: bool,
    /// Advances by one per step. A waiting thread moves on when it does.
    ticks: u64,
    pace: Option<Duration>,
    /// Goes up at each power cut, so that events from before it are ignored.
    boot: u64,
    disk: SimFs,
    db: Option<Arc<Db>>,
    queue: VecDeque<Writes>,
    /// Keys per automatic transaction. 0 is none.
    load: usize,
    events: Sender<String>,
}

impl Session {
    fn start() -> (Arc<Self>, Receiver<String>) {
        let (events, receiver) = channel();
        let session = Arc::new(Self {
            state: Mutex::new(SessionState {
                ended: false,
                ticks: 0,
                pace: None,
                boot: 0,
                disk: SimFs::new(),
                db: None,
                queue: VecDeque::new(),
                load: 0,
                events,
            }),
            changed: Condvar::new(),
        });
        let (clock, writer) = (session.clone(), session.clone());
        thread::spawn(move || clock.run_clock());
        thread::spawn(move || writer.run_writer());
        (session, receiver)
    }

    fn update(&self, change: impl FnOnce(&mut SessionState)) -> String {
        change(&mut self.state.lock().unwrap());
        self.changed.notify_all();
        "{}".into()
    }

    fn end(&self) {
        self.update(|s| {
            s.ended = true;
            s.disk.set_fault(Some(Fault::PowerOff(0)));
        });
    }

    fn tick(&self, n: u64) -> String {
        for _ in 0..n.min(1000) {
            self.update(|s| s.ticks += 1);
            if n > 1 {
                // Lets the engine's threads take each step.
                thread::sleep(Duration::from_micros(500));
            }
        }
        "{}".into()
    }

    fn set_pace(&self, ms: Option<u64>) -> String {
        self.update(|s| s.pace = ms.map(|ms| Duration::from_millis(ms.clamp(10, 10_000))))
    }

    fn set_load(&self, keys: usize) -> String {
        self.update(|s| s.load = keys.min(20))
    }

    fn queue(&self, writes: Writes) -> String {
        self.update(|s| s.queue.push_back(writes))
    }

    /// Swaps in what a power cut would leave of the disk, then makes everything
    /// the old database still tries fail.
    fn crash(&self) -> String {
        self.update(|s| {
            let after = s.disk.crash(Crash::LoseUnsynced);
            std::mem::replace(&mut s.disk, after).set_fault(Some(Fault::PowerOff(0)));
            s.boot += 1;
            s.queue.clear();
            s.db = None;
            let _ = s.events.send(r#"{"type":"PowerCut"}"#.into());
        })
    }

    fn explain(&self, key: &str) -> String {
        let db = self.state.lock().unwrap().db.clone();
        let Some(db) = db else {
            return r#"{"recovering":true}"#.into();
        };
        match db.begin_read().explain(key) {
            Ok((value, probes)) => {
                let probes = probes.iter().map(|p| {
                    let at = match &p.place {
                        Place::Memtable => "mem".to_string(),
                        Place::FrozenMemtable { wal } => format!("frozen:{wal}"),
                        Place::Table { id, .. } => format!("sst:{id}"),
                    };
                    let level = match p.place {
                        Place::Table { level, .. } => level as i64,
                        _ => -1,
                    };
                    let outcome = match p.outcome {
                        Outcome::Found => "found",
                        Outcome::Deleted => "deleted",
                        Outcome::Missing => "missing",
                        Outcome::Filtered => "filtered",
                    };
                    format!(r#"{{"at":"{at}","level":{level},"outcome":"{outcome}"}}"#)
                });
                format!(
                    r#"{{"value":{},"probes":[{}]}}"#,
                    value.map_or("null".into(), |v| json_string(&v)),
                    probes.collect::<Vec<_>>().join(",")
                )
            }
            Err(e) => format!(r#"{{"error":{}}}"#, json_string(e.to_string().as_bytes())),
        }
    }

    /// Reports an event, then blocks the engine thread until the next tick.
    fn on_event(&self, boot: u64, event: &Event) {
        let mut s = self.state.lock().unwrap();
        if s.ended || s.boot != boot {
            return;
        }
        let _ = s.events.send(event_json(event));
        let now = s.ticks;
        while !s.ended && s.boot == boot && s.ticks == now {
            s = self.changed.wait(s).unwrap();
        }
    }

    fn run_clock(&self) {
        let mut s = self.state.lock().unwrap();
        let mut last = Instant::now();
        while !s.ended {
            let Some(pace) = s.pace else {
                s = self.changed.wait(s).unwrap();
                last = Instant::now();
                continue;
            };
            let left = pace.saturating_sub(last.elapsed());
            if left.is_zero() {
                s.ticks += 1;
                last = Instant::now();
                self.changed.notify_all();
            } else {
                s = self.changed.wait_timeout(s, left).unwrap().0;
            }
        }
    }

    /// Opens the database, and again after each power cut, and runs all writes.
    fn run_writer(self: Arc<Self>) {
        let mut random = 0x5EED;
        loop {
            let (boot, disk) = {
                let s = self.state.lock().unwrap();
                if s.ended {
                    return;
                }
                (s.boot, s.disk.clone())
            };
            let listener = self.clone();
            let opts = options().on_event(move |e| listener.on_event(boot, &e));
            // Fails if the power is cut during recovery; then just go again.
            if let Ok(db) = Db::open_with("/demo", opts, Arc::new(disk)) {
                let db = Arc::new(db);
                {
                    let mut s = self.state.lock().unwrap();
                    if s.boot == boot {
                        s.db = Some(db.clone());
                    }
                }
                while let Some(writes) = self.next_writes(boot, &mut random) {
                    if write(&db, &writes).is_err() {
                        break;
                    }
                }
            }
            // An error other than from a power cut would loop forever here.
            let mut s = self.state.lock().unwrap();
            while s.boot == boot && !s.ended {
                s = self.changed.wait(s).unwrap();
            }
        }
    }

    fn next_writes(&self, boot: u64, random: &mut u64) -> Option<Writes> {
        let mut below = |n: u64| {
            // A linear congruential generator is random enough to look at.
            *random = random.wrapping_mul(0x5851_F42D_4C95_7F2D).wrapping_add(1);
            (*random >> 33) % n
        };
        let mut s = self.state.lock().unwrap();
        loop {
            if s.ended || s.boot != boot {
                return None;
            }
            if let Some(writes) = s.queue.pop_front() {
                return Some(writes);
            }
            if s.load > 0 {
                let mut write = || {
                    let value = (below(100) >= 15).then(|| format!("v{}", below(1000)));
                    (format!("{:03}", below(KEYS)), value)
                };
                return Some((0..s.load).map(|_| write()).collect());
            }
            s = self.changed.wait(s).unwrap();
        }
    }
}

fn write(db: &Db, writes: &Writes) -> dorradb::Result<()> {
    let mut tx = db.begin_write()?;
    for (key, value) in writes {
        match value {
            Some(v) => tx.set(key, v)?,
            None => tx.delete(key)?,
        }
    }
    tx.commit()
}

fn event_json(event: &Event) -> String {
    let items = |items: &[Item]| {
        let item = |i: &Item| {
            let value = i.value.as_ref().map_or("null".into(), |v| json_string(v));
            format!(r#"[{},{},{value}]"#, json_string(&i.key), i.seq)
        };
        format!("[{}]", items.iter().map(item).collect::<Vec<_>>().join(","))
    };
    let table = |t: &TableContents| format!(r#"{{"id":{},"items":{}}}"#, t.id, items(&t.items));
    let fields = match event {
        Event::Loaded { levels } => {
            let level = |l: &Vec<TableContents>| {
                format!("[{}]", l.iter().map(table).collect::<Vec<_>>().join(","))
            };
            let levels = levels.iter().map(level).collect::<Vec<_>>().join(",");
            format!(r#""Loaded","levels":[{levels}]"#)
        }
        Event::Replayed { items: i } => format!(r#""Replayed","items":{}"#, items(i)),
        Event::Opened { wal } => format!(r#""Opened","wal":{wal}"#),
        Event::WalAppended { wal, seq, items: i } => {
            format!(
                r#""WalAppended","wal":{wal},"seq":{seq},"items":{}"#,
                items(i)
            )
        }
        Event::WalSynced { wal, seq } => format!(r#""WalSynced","wal":{wal},"seq":{seq}"#),
        Event::Committed { seq } => format!(r#""Committed","seq":{seq}"#),
        Event::MemtableFrozen { frozen, wal } => {
            format!(r#""MemtableFrozen","frozen":{frozen},"wal":{wal}"#)
        }
        Event::WritesStalled { l0_tables, frozen } => {
            format!(r#""WritesStalled","l0":{l0_tables},"frozen":{frozen}"#)
        }
        Event::TableWritten { level, table: t } => {
            format!(r#""TableWritten","level":{level},"table":{}"#, table(t))
        }
        Event::Flushed { wal, table } => format!(r#""Flushed","wal":{wal},"table":{table}"#),
        Event::WalDeleted { wal } => format!(r#""WalDeleted","wal":{wal}"#),
        Event::CompactionStarted {
            level,
            upper,
            lower,
        } => format!(r#""CompactionStarted","level":{level},"upper":{upper:?},"lower":{lower:?}"#),
        Event::CompactionFinished {
            level,
            inputs,
            outputs,
            dropped,
        } => format!(
            r#""CompactionFinished","level":{level},"inputs":{inputs:?},"outputs":{outputs:?},"dropped":{dropped}"#
        ),
        // Added to the engine later; the page skips what it doesn't know.
        _ => r#""Other""#.into(),
    };
    format!(r#"{{"type":{fields}}}"#)
}
