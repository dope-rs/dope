use dope_manifold::log;
use dope_sys::thread;
use std::{fmt, fs, io, process};

type Logger = log::Stderr;

const LINES: usize = 20_000;

fn text(name: &str) -> String {
    use dope_test::Child;
    let output = Child::new(name).output();
    assert!(output.status.success(), "{output:?}");
    String::from_utf8(output.stderr).expect("text")
}

fn split(line: &str) -> (&str, &str, &str) {
    let (time, rest) = line.split_at(24);
    let (level, rest) = rest.split_at(7);
    (time, level.trim(), rest)
}

fn seconds(time: &str) -> u64 {
    use std::ops::Range;
    let part = |range: Range<usize>| time[range].parse::<u64>().expect("digits");
    assert_eq!(
        time.replace(|c: char| c.is_ascii_digit(), "0"),
        "0000-00-00T00:00:00.000Z"
    );
    let (year, month, day) = (part(0..4), part(5..7), part(8..10));
    let past = |year: u64| year * 365 + year / 4 - year / 100 + year / 400;
    let ahead = [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334];
    let is_leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let days = past(year - 1) - past(1969) + ahead[month as usize - 1] + day - 1;
    let days = days + u64::from(is_leap && month > 2);
    days * 86_400 + part(11..13) * 3600 + part(14..16) * 60 + part(17..19)
}

fn now() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.expect("time").as_secs()
}

#[test]
fn line() {
    let begin = now();
    let text = text("plain");
    let lines: Vec<_> = text.lines().map(split).collect();
    let said: Vec<_> = lines
        .iter()
        .map(|&(_, level, rest)| (level, rest))
        .collect();
    assert_eq!(
        said,
        [
            ("ERROR", "[main] GET /a: no row for 7"),
            ("WARN", "[main] 10.0.0.5:5432: connection refused"),
            ("INFO", "[main] ready"),
        ]
    );
    for (time, ..) in lines {
        assert!((begin..=now()).contains(&seconds(time)), "{time}");
    }
}

#[test]
#[ignore = "run by line"]
fn plain() {
    let id = 7;
    log::error!("GET {}: no row for {id}", "/a");
    log::warn!("10.0.0.5:5432: connection refused");
    log::info!("ready");
}

struct Loud(u32);

impl fmt::Display for Loud {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        log::warn!("inside {}", self.0);
        write!(f, "loud {}", self.0)
    }
}

#[test]
fn shapes() {
    let text = text("odd");
    let lines: Vec<_> = text.lines().map(|line| split(line).2).collect();
    assert_eq!(lines[0], r"[main] one\ntwo\r\x1b[31m\x00 네 é");
    assert_eq!(text.lines().nth(1).expect("long").len(), 4095);
    assert!(lines[1].ends_with("aaa..."));
    assert!(lines[2].ends_with("é..."));
    assert_eq!(lines[3], "[main] inside 1");
    assert_eq!(lines[4], "[main] loud 1");
    assert_eq!(lines.len(), 5);
}

#[test]
#[ignore = "run by shapes"]
fn odd() {
    log::info!("one\ntwo\r\x1b[31m\0 네 é");
    log::info!("{}", "a".repeat(10_000));
    log::info!("{}", "é".repeat(10_000));
    log::info!("{}", Loud(1));
}

#[test]
fn foreign() {
    let text = text("strange");
    let lines: Vec<_> = text.lines().collect();
    assert_eq!(lines.len(), 5);
    assert_eq!(split(lines[0]).2, "[2] one");
    assert_eq!(lines[1], r#"{"event":7}"#);
    assert_eq!(split(lines[2]).2, "[2] two");
    assert_eq!(lines[3], "x".repeat(10_000));
    assert_eq!(split(lines[4]).2, "[2] 1 line lost");
}

#[test]
#[ignore = "run by foreign"]
fn strange() {
    use dope_manifold::log::Log;
    thread::Worker(2).begin();
    let _ = Logger::flush();
    log::info!("one");
    Logger::line(br#"{"event":7}"#, false);
    log::info!("two");
    Logger::line(&[b'x'; 10_000], false);
    Logger::line(&[b'y'; 60_000], false);
    let _ = Logger::flush();
}

#[test]
fn pass() {
    let lines = text("passes");
    let lines: Vec<_> = lines.lines().map(|line| split(line).2).collect();
    assert_eq!(
        lines,
        ["[3] one", "[3] two", "[3] three", "[3] four", "[3] last"]
    );
}

#[test]
#[ignore = "run by pass"]
fn passes() {
    use dope_manifold::log::Log;
    use std::thread::spawn;
    let run = spawn(|| {
        thread::Worker(3).begin();
        log::info!("one");
        log::info!("two");
        let _ = Logger::flush();
        log::info!("three");
        log::warn!("four");
        log::info!("last");
    });
    run.join().expect("worker");
}

#[test]
fn held() {
    let home = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "held");
    let file = fs::File::create(home.join("stderr")).expect("file");
    let mut child = start("holds", file);
    assert!(child.wait().expect("end").success());
}

#[test]
#[ignore = "run by held"]
fn holds() {
    use dope_manifold::log::Log;
    let size = || {
        use dope_sys::{fd::Output, file::Facts};
        use std::os::fd::AsFd as _;
        Facts::read(Output::Stderr.as_fd()).expect("stderr").size
    };
    thread::Worker(1).begin();
    log::info!("before any pass");
    let begin = size();
    assert_ne!(begin, 0, "nobody would come back for it");
    let _ = Logger::flush();
    for _ in 0..3 {
        log::info!("in a pass");
        assert_eq!(size(), begin);
    }
    let _ = Logger::flush();
    assert_eq!(
        size() - begin,
        3 * "2026-12-22T14:20:05.123Z  INFO [1] in a pass\n".len() as u64
    );
}

fn start(name: &str, stderr: impl Into<process::Stdio>) -> process::Child {
    use std::{env::current_exe, process::Command};
    Command::new(current_exe().expect("this test"))
        .args(["--exact", name, "--ignored"])
        .stdin(process::Stdio::piped())
        .stdout(process::Stdio::piped())
        .stderr(stderr)
        .spawn()
        .expect("child")
}

fn told(from: &mut impl io::Read) {
    let mut byte = [0];
    while byte != *b"!" {
        from.read_exact(&mut byte).expect("a word");
    }
}

fn full(mut child: process::Child, mut read: impl io::Read) {
    use std::io::Write;
    let mut stdout = child.stdout.take().expect("stdout");
    told(&mut stdout);
    let mut stdin = child.stdin.take().expect("stdin");
    stdin.write_all(b"?").expect("a reader");
    let mut bytes = Vec::new();
    read.read_to_end(&mut bytes).expect("lines");
    let end = child.wait().expect("end");
    let text = String::from_utf8(bytes).expect("whole lines");
    let tail = text.len().saturating_sub(400);
    assert!(end.success(), "{end}: ..{}", &text[tail..]);
    let mut next = 0;
    let mut lost = 0;
    for line in text.lines() {
        let (_, level, rest) = split(line);
        let rest = rest.strip_prefix("[0] ").expect("worker");
        if level == "WARN" {
            let (count, _) = rest.split_once(' ').expect("count");
            let count: usize = count.parse().expect("number");
            lost += count;
            next += count;
        } else {
            assert_eq!(rest.trim_end_matches('.'), format!("line {next}"));
            next += 1;
        }
    }
    assert_eq!(next, LINES + 1);
    assert!(lost > 0, "nothing was lost");
}

#[test]
#[ignore = "run by pipe and socket"]
fn stuck() {
    use dope_manifold::log::Log;
    use std::{
        io::{Read, Write, stdin},
        time::Instant,
    };
    thread::Worker(0).begin();
    for n in 0..LINES {
        log::info!("line {n}");
        if n % 7 == 0 {
            let _ = Logger::flush();
        }
    }
    assert!(
        Logger::flush().is_continue(),
        "somebody has to come back for it"
    );
    let mut stdout = io::stdout();
    stdout.write_all(b"!").expect("word");
    stdout.flush().expect("word");
    stdin().read_exact(&mut [0]).expect("a reader");
    let begin = Instant::now();
    while Logger::flush().is_continue() {
        use std::{thread::sleep, time::Duration};
        assert!(begin.elapsed() < Duration::from_secs(20), "still unsaid");
        sleep(Duration::from_millis(1));
    }
    log::error!("line {LINES}");
}

#[test]
fn pipe() {
    let (read, write) = io::pipe().expect("pipe");
    full(start("stuck", write), read);
}

#[test]
fn socket() {
    use std::os::{fd::OwnedFd, unix::net::UnixStream};
    let (read, write) = UnixStream::pair().expect("sockets");
    full(start("stuck", OwnedFd::from(write)), read);
}

#[test]
fn file() {
    use std::fs::read_to_string;
    let home = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "log");
    let path = home.join("stderr");
    let mut child = start("many", fs::File::create(&path).expect("file"));
    drop(child.stdin.take());
    assert!(child.wait().expect("end").success());
    let text = read_to_string(&path).expect("text");
    let lines: Vec<_> = text.lines().map(|line| split(line).2).collect();
    assert_eq!(lines.len(), 4 * LINES);
    for worker in 0..4 {
        let head = format!("[{worker}] ");
        let own = lines.iter().filter_map(|line| line.strip_prefix(&head));
        assert!(own.eq((0..LINES).map(|n| format!("line {n}"))));
    }
}

#[test]
fn several() {
    use std::io::Read;
    let (mut read, write) = io::pipe().expect("pipe");
    let mut child = start("many", write);
    let mut text = String::new();
    read.read_to_string(&mut text).expect("whole lines");
    assert!(child.wait().expect("end").success());
    let lines: Vec<_> = text.lines().map(split).collect();
    let mut next = [0; 4];
    for (_, level, rest) in lines {
        let at: usize = rest[1..2].parse().expect("worker");
        if level == "WARN" {
            let count = rest[4..].split(' ').next().expect("count");
            next[at] += count.parse::<usize>().expect("number");
        } else {
            assert_eq!(rest[4..], format!("line {}", next[at]));
            next[at] += 1;
        }
    }
    assert!(next.iter().all(|&next| next <= LINES));
}

#[test]
#[ignore = "run by file, several and gone"]
fn many() {
    use dope_manifold::log::Log;
    use std::thread::scope;
    scope(|scope| {
        let workers = [0, 1, 2, 3].map(|at| {
            scope.spawn(move || {
                thread::Worker(at).begin();
                for n in 0..LINES {
                    log::info!("line {n}");
                    if n % 50 == 0 {
                        let _ = Logger::flush();
                    }
                }
            })
        });
        for worker in workers {
            worker.join().expect("worker");
        }
    });
}

#[test]
fn gone() {
    let (read, write) = io::pipe().expect("pipe");
    drop(read);
    let mut child = start("many", write);
    drop(child.stdin.take());
    assert!(child.wait().expect("end").success());
}
