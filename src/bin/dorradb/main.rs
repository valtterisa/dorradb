//! Command-line tool: read and write a database, check it, or watch it work.

mod viz;

use std::io::{self, BufRead, Read, Write};
use std::process::ExitCode;

use dorradb::{Db, Options, Result, Stats};

const NOT_FOUND: u8 = 2;

const USAGE: &str = "\
dorradb: embedded key-value store

  dorradb                      interactive shell
  dorradb get <key>            print a value (exit code 2 if missing)
  dorradb set <key> <value>    save a value; '-' reads it from stdin
  dorradb delete <key>
  dorradb scan [prefix]        list keys and values in order
  dorradb status               sizes and counters
  dorradb verify               read everything and check it for damage
  dorradb viz [--port 7878]    watch a demo database work, in the browser
  dorradb version

  --db PATH    database directory (default: $DORRADB_PATH or ./app.dorradb)
  --json       JSON output for get and status";

const SHELL_HELP: &str = "\
  set <key> <value>   save
  get <key>           read
  del <key>           delete
  scan [prefix]       list
  stats               info
  quit";

fn main() -> ExitCode {
    let mut args = std::env::args().skip(1);
    let (mut path, mut port, mut json, mut words) = (None, None, false, Vec::new());
    while let Some(arg) = args.next() {
        // Everything after the command's first word is data for `set`.
        let is_value = words.len() >= 2;
        match arg.as_str() {
            _ if is_value => words.push(arg),
            "--db" => path = args.next(),
            "--port" => port = args.next(),
            "--json" => json = true,
            "-h" | "--help" | "help" => {
                println!("{USAGE}");
                return ExitCode::SUCCESS;
            }
            _ => match arg.strip_prefix("--db=") {
                Some(p) => path = Some(p.into()),
                None => words.push(arg),
            },
        }
    }
    // Options may also follow the command's arguments, except for `set`.
    if words.first().is_some_and(|w| w != "set") {
        while let Some(i) = words.iter().position(|w| w == "--json" || w == "--db") {
            if words.remove(i) == "--json" {
                json = true;
            } else if i < words.len() {
                path = Some(words.remove(i));
            }
        }
    }
    let path = path
        .or_else(|| std::env::var("DORRADB_PATH").ok().filter(|p| !p.is_empty()))
        .unwrap_or_else(|| "app.dorradb".into());

    let words: Vec<&str> = words.iter().map(String::as_str).collect();
    let result = match words[..] {
        ["version"] => {
            println!("dorradb {}", env!("CARGO_PKG_VERSION"));
            return ExitCode::SUCCESS;
        }
        ["viz"] => match port.as_deref().unwrap_or("7878").parse() {
            Ok(port) => viz::serve(port)
                .map_err(Into::into)
                .map(|()| ExitCode::SUCCESS),
            Err(_) => return usage("--port needs a number"),
        },
        [] | ["shell"] => with_db(&path, |db| shell(db, &path)),
        ["get", key] => with_db(&path, |db| get(db, key, json)),
        ["set", key, ref value @ ..] if !value.is_empty() => with_db(&path, |db| {
            if value == ["-"] {
                let mut data = Vec::new();
                io::stdin().read_to_end(&mut data)?;
                db.set(key, data)?;
            } else {
                db.set(key, value.join(" "))?;
            }
            Ok(ExitCode::SUCCESS)
        }),
        ["delete" | "del", key] => with_db(&path, |db| {
            db.delete(key)?;
            Ok(ExitCode::SUCCESS)
        }),
        ["scan"] => with_db(&path, |db| scan(db, "")),
        ["scan", prefix] => with_db(&path, |db| scan(db, prefix)),
        ["status"] => with_db(&path, |db| {
            let stats = db.stats();
            print!(
                "{}",
                if json {
                    status_json(&path, &stats)
                } else {
                    status(&path, &stats)
                }
            );
            Ok(ExitCode::SUCCESS)
        }),
        ["verify"] => with_db(&path, |db| {
            db.verify()?;
            println!("ok");
            Ok(ExitCode::SUCCESS)
        }),
        _ => return usage(&format!("don't understand: {}", words.join(" "))),
    };
    result.unwrap_or_else(|e| {
        eprintln!("error: {e}");
        ExitCode::FAILURE
    })
}

fn usage(problem: &str) -> ExitCode {
    eprintln!("{problem}\n\n{USAGE}");
    ExitCode::FAILURE
}

fn with_db(path: &str, run: impl FnOnce(&Db) -> Result<ExitCode>) -> Result<ExitCode> {
    let db = Db::open(path, Options::default())?;
    let code = run(&db)?;
    db.close()?;
    Ok(code)
}

fn get(db: &Db, key: &str, json: bool) -> Result<ExitCode> {
    let Some(value) = db.get(key)? else {
        return Ok(ExitCode::from(NOT_FOUND));
    };
    let mut out = io::stdout().lock();
    if json {
        writeln!(out, "{{\"value\":{}}}", json_string(&value))?;
    } else {
        out.write_all(&value)?;
        if value.last() != Some(&b'\n') {
            out.write_all(b"\n")?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

fn scan(db: &Db, prefix: &str) -> Result<ExitCode> {
    let mut out = io::BufWriter::new(io::stdout().lock());
    for pair in db.begin_read().prefix(prefix) {
        let (key, value) = pair?;
        let line = [&key[..], b"\t", &value, b"\n"].concat();
        match out.write_all(&line) {
            // For example, piped into `head`.
            Err(e) if e.kind() == io::ErrorKind::BrokenPipe => return Ok(ExitCode::SUCCESS),
            result => result?,
        }
    }
    match out.flush() {
        Err(e) if e.kind() != io::ErrorKind::BrokenPipe => Err(e.into()),
        _ => Ok(ExitCode::SUCCESS),
    }
}

fn status(path: &str, s: &Stats) -> String {
    let mut out = format!(
        "path={path}\nsequence={}\nmemtable_entries={}\nmemtable_bytes={}\n\
         table_entries={}\ntombstones={}\ntable_bytes={}\n",
        s.sequence,
        s.memtable_entries,
        s.memtable_bytes,
        s.table_entries,
        s.tombstones,
        s.table_bytes()
    );
    for (n, level) in s.levels.iter().enumerate() {
        if level.tables > 0 {
            out += &format!("l{n}_tables={}\nl{n}_bytes={}\n", level.tables, level.bytes);
        }
    }
    out
}

fn status_json(path: &str, s: &Stats) -> String {
    let levels = s.levels.iter();
    let levels = levels.map(|l| format!("{{\"tables\":{},\"bytes\":{}}}", l.tables, l.bytes));
    format!(
        "{{\"path\":{},\"sequence\":{},\"memtable_entries\":{},\"memtable_bytes\":{},\
         \"table_entries\":{},\"tombstones\":{},\"table_bytes\":{},\"levels\":[{}]}}\n",
        json_string(path.as_bytes()),
        s.sequence,
        s.memtable_entries,
        s.memtable_bytes,
        s.table_entries,
        s.tombstones,
        s.table_bytes(),
        levels.collect::<Vec<_>>().join(",")
    )
}

/// Quotes text for JSON. Bytes that aren't UTF-8 become replacement characters.
fn json_string(data: &[u8]) -> String {
    let mut out = String::from("\"");
    for c in String::from_utf8_lossy(data).chars() {
        match c {
            '"' => out += "\\\"",
            '\\' => out += "\\\\",
            '\n' => out += "\\n",
            c if c < ' ' => out += &format!("\\u{:04x}", c as u32),
            c => out.push(c),
        }
    }
    out + "\""
}

fn shell(db: &Db, path: &str) -> Result<ExitCode> {
    eprintln!("Opened {path}. Type help for commands.");
    let mut lines = io::stdin().lock().lines();
    loop {
        eprint!("dorradb> ");
        let Some(line) = lines.next() else { break };
        let line = line?;
        let words: Vec<&str> = line.split_whitespace().collect();
        let Some((command, args)) = words.split_first() else {
            continue;
        };
        let result = match (command.to_lowercase().as_str(), args) {
            ("q" | "quit" | "exit", _) => break,
            ("h" | "help" | "?", _) => {
                eprintln!("{SHELL_HELP}");
                Ok(())
            }
            ("get", [key]) => db.get(key).map(|value| match value {
                Some(v) => println!("{}", String::from_utf8_lossy(&v)),
                None => println!("(missing)"),
            }),
            ("set", [key, value @ ..]) if !value.is_empty() => {
                db.set(key, value.join(" ")).map(|()| println!("saved"))
            }
            ("del" | "delete" | "rm", [key]) => db.delete(key).map(|()| println!("deleted")),
            ("scan", []) => scan(db, "").map(drop),
            ("scan", [prefix]) => scan(db, prefix).map(drop),
            ("stats" | "status", _) => {
                print!("{}", status(path, &db.stats()));
                Ok(())
            }
            _ => {
                eprintln!("don't understand {line:?}; type help");
                Ok(())
            }
        };
        if let Err(e) = result {
            eprintln!("error: {e}");
        }
    }
    Ok(ExitCode::SUCCESS)
}
