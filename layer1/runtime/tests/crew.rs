use dope_sys::kernel;
use std::{fmt, fs, io, num, path, process, thread, time};

#[derive(Clone, Copy, clap::ValueEnum)]
enum Case {
    Serve,
    Stuck,
    Fail,
    Both,
    Panic,
    Finish,
    Late,
    Mute,
    Where,
}

#[derive(clap::Parser)]
struct Args {
    #[arg(long)]
    case: Option<Case>,
    #[arg(long, default_value = "4")]
    workers: num::NonZeroUsize,
    #[arg(long)]
    loose: bool,
    #[arg(long)]
    jobs: Option<usize>,
    #[arg(long)]
    marker: Option<path::PathBuf>,
    #[arg(long)]
    gate: Option<path::PathBuf>,
    #[arg(trailing_var_arg = true, allow_hyphen_values = true, hide = true)]
    rest: Vec<String>,
}

struct Work {
    case: Case,
    gate: Option<path::PathBuf>,
}

enum Cause {
    Refused { worker: usize },
    Ready(io::Error),
    Poll(kernel::Error),
}

impl fmt::Display for Cause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refused { worker } => write!(f, "worker {worker} was refused"),
            Self::Ready(cause) => cause.fmt(f),
            Self::Poll(cause) => cause.fmt(f),
        }
    }
}

fn rest(stop: &io::PipeReader) -> Result<(), Cause> {
    loop {
        use dope_sys::fd::poll::Entry;
        use std::os::fd::AsFd as _;
        let mut entry = [Entry::readable(stop.as_fd())];
        let count = Entry::wait(&mut entry, None).map_err(Cause::Poll)?;
        if count.is_some() {
            return Ok(());
        }
    }
}

fn tell(ready: dope_runtime::Ready<'_>) -> Result<(), Cause> {
    ready.tell().map_err(Cause::Ready)
}

impl dope_runtime::Job for Work {
    type Error = Cause;

    fn run(self, seat: dope_runtime::Seat<'_>) -> Result<(), Cause> {
        let (index, _) = seat.share.into();
        assert!(!is_alone(), "the first thread waits for its workers");
        if let Case::Where = self.case {
            println!("{} CPUs", cpus());
            return Ok(());
        }
        println!("part {index} {:?}", seat.share.of(10));
        match (self.case, index) {
            (Case::Finish, _) => return Ok(()),
            (Case::Both, _) => return Err(Cause::Refused { worker: index }),
            (Case::Panic, 1) => panic!("worker broke"),
            (Case::Panic, _) | (Case::Mute, 0) => return rest(seat.stop),
            (Case::Late, 0) => {
                let gate = self.gate.as_ref().expect("gate");
                while !gate.exists() {
                    thread::sleep(time::Duration::from_millis(5));
                }
            }
            _ => {}
        }
        tell(seat.ready)?;
        match (self.case, index) {
            (Case::Fail, 1) => {
                thread::sleep(time::Duration::from_millis(100));
                Err(Cause::Refused { worker: index })
            }
            (Case::Stuck, 0) => loop {
                thread::sleep(time::Duration::from_secs(1));
            },
            (Case::Stuck, _) => {
                rest(seat.stop)?;
                let gone = self.gate.expect("gate").with_extension(index.to_string());
                fs::write(gone, "").map_err(Cause::Ready)
            }
            _ => rest(seat.stop),
        }
    }
}

/// how many CPUs this thread may use
fn cpus() -> usize {
    use dope::native::Host;
    use dope_sys::thread::Thread as _;
    Host::current().expect("CPUs").len()
}

fn is_alone() -> bool {
    use dope::native::Host;
    use dope_sys::thread::Thread as _;
    Host::is_alone()
}

fn child(args: Args, case: Case) -> std::process::ExitCode {
    use dope_runtime::{Marker, Process};
    assert!(is_alone(), "a program begins with one thread");
    let notify = args.marker.map(|path| Marker::new(path).expect("marker"));
    let process = if args.loose {
        Process::loose()
    } else {
        Process::current(Some(args.workers)).expect("cpus")
    };
    let count = args.jobs.unwrap_or(process.count().get());
    let jobs = (0..count).map(|_| Work {
        case,
        gate: args.gate.clone(),
    });
    match process.run(jobs, notify) {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(cause) => {
            eprintln!("Error: {cause}");
            std::process::ExitCode::FAILURE
        }
    }
}

const TERM: i32 = 15;
const INT: i32 = 2;
const LIMIT: time::Duration = time::Duration::from_secs(60);

fn command<const DEAF: bool>(case: &str, args: &[&str]) -> process::Command {
    use std::env::current_exe;
    let exe = current_exe().expect("this test");
    let mut command = if DEAF {
        let mut shell = process::Command::new("sh");
        shell
            .args(["-c", "trap '' INT TERM; exec \"$0\" \"$@\""])
            .arg(exe);
        shell
    } else {
        process::Command::new(exe)
    };
    command.args(["--case", case]).args(args);
    command
}

fn run(case: &str, args: &[&str]) -> (process::ExitStatus, String, String) {
    use dope_test::Child;
    let output = Child::from(command::<false>(case, args)).output();
    let out = String::from_utf8(output.stdout).expect("worker output");
    let err = String::from_utf8(output.stderr).expect("worker diagnostics");
    (output.status, out, err)
}

struct Live(process::Child);

impl Drop for Live {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Live {
    fn start<const DEAF: bool>(case: &str, args: &[&str]) -> Self {
        use std::process::Stdio;
        let mut command = command::<DEAF>(case, args);
        command.stdout(Stdio::piped());
        command.stderr(Stdio::piped());
        Self(command.spawn().expect("child"))
    }

    fn signal(&self, number: i32) {
        let args = [format!("-{number}"), self.0.id().to_string()];
        let status = process::Command::new("kill").args(args).status();
        assert!(status.expect("kill").success());
    }

    fn wait(&mut self) -> process::ExitStatus {
        let begin = time::Instant::now();
        loop {
            if let Some(status) = self.0.try_wait().expect("wait") {
                return status;
            }
            assert!(begin.elapsed() < LIMIT, "still alive");
            thread::sleep(time::Duration::from_millis(2));
        }
    }

    fn end(mut self) -> (process::ExitStatus, String) {
        use std::io::read_to_string;
        let status = self.wait();
        read_to_string(self.0.stdout.take().expect("out")).expect("worker output");
        let err = read_to_string(self.0.stderr.take().expect("err")).expect("worker diagnostics");
        (status, err)
    }
}

fn place(name: &str) -> (dope_test::Dir, path::PathBuf) {
    let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), name);
    let mark = dir.join("ready");
    (dir, mark)
}

fn text(path: &path::Path) -> &str {
    path.to_str().expect("path")
}

fn appear(path: &path::Path) {
    let begin = time::Instant::now();
    while !path.exists() {
        assert!(begin.elapsed() < LIMIT, "no {path:?}");
        thread::sleep(time::Duration::from_millis(2));
    }
}

fn stop() {
    for number in [TERM, INT] {
        let (_dir, mark) = place("stop");
        let child = Live::start::<false>("serve", &["--marker", text(&mark)]);
        appear(&mark);
        child.signal(number);
        let (status, err) = child.end();
        assert!(status.success(), "{status:?} {err}");
    }
}

fn second<const DEAF: bool>() {
    for (first, next) in [(TERM, TERM), (TERM, INT), (INT, TERM), (INT, INT)] {
        let (dir, mark) = place("second");
        let gate = dir.join("gate");
        let args = ["--marker", text(&mark), "--gate", text(&gate)];
        let mut child = Live::start::<DEAF>("stuck", &args);
        appear(&mark);
        child.signal(first);
        for worker in ["1", "2", "3"] {
            appear(&gate.with_extension(worker));
        }
        thread::sleep(time::Duration::from_millis(50));
        assert!(
            child.0.try_wait().expect("wait").is_none(),
            "one worker is stuck"
        );
        child.signal(next);
        let (status, err) = child.end();
        assert_eq!((status.code(), err.as_str()), (Some(128 + next), ""));
    }
}

fn fail() {
    let (status, _, err) = run("fail", &[]);
    assert_eq!(status.code(), Some(1));
    assert_eq!(err, "Error: worker 1 was refused\n");
}

fn whole() {
    for _ in 0..20 {
        let (status, _, err) = run("both", &["--workers", "16"]);
        assert_eq!(status.code(), Some(1));
        let whole =
            |line: &str| line.starts_with("Error: worker ") && line.ends_with(" was refused");
        assert!(!err.is_empty() && err.lines().all(whole), "{err}");
    }
}

fn broken() {
    let (status, err) = Live::start::<false>("panic", &[]).end();
    assert!(!status.success());
    assert!(err.contains("worker broke"), "{err}");
}

fn finish() {
    let (status, out, _) = run("finish", &[]);
    assert!(status.success());
    let mut parts: Vec<_> = out.lines().collect();
    parts.sort_unstable();
    assert_eq!(
        parts,
        ["part 0 0..3", "part 1 3..6", "part 2 6..8", "part 3 8..10"]
    );
}

/// how many CPUs a thread has that is bound to one: some systems bind none
fn left() -> usize {
    let bound = || {
        use dope::native::Host;
        use dope_sys::thread::Thread as _;
        let mut cpus = Host::current().expect("CPUs");
        Host::bind(cpus.next().expect("a CPU")).expect("bound");
        crate::cpus()
    };
    use std::thread::spawn;
    spawn(bound).join().expect("a thread")
}

/// each worker is bound to its CPU, a loose one has all of them
fn bound() {
    let (status, out, _) = run("where", &[]);
    assert!(status.success());
    assert_eq!(out, format!("{} CPUs\n", left()).repeat(4));
    let (status, out, _) = run("where", &["--loose"]);
    assert!(status.success());
    assert_eq!(out, format!("{} CPUs\n", cpus()));
}

fn all() {
    let (dir, mark) = place("all");
    let gate = dir.join("gate");
    let args = ["--marker", text(&mark), "--gate", text(&gate)];
    let child = Live::start::<false>("late", &args);
    thread::sleep(time::Duration::from_millis(200));
    assert!(!mark.exists(), "one worker has not told yet");
    fs::write(&gate, "").expect("gate");
    appear(&mark);
    child.signal(TERM);
    assert!(child.end().0.success());
}

fn early() {
    let (_dir, mark) = place("early");
    let child = Live::start::<false>("mute", &["--marker", text(&mark)]);
    thread::sleep(time::Duration::from_millis(200));
    child.signal(TERM);
    assert!(child.end().0.success());
    assert!(!mark.exists(), "never ready");
}

fn slow() {
    let (dir, mark) = place("slow");
    let gate = dir.join("gate");
    let args = ["--marker", text(&mark), "--gate", text(&gate)];
    let child = Live::start::<false>("late", &args);
    thread::sleep(time::Duration::from_millis(200));
    child.signal(TERM);
    thread::sleep(time::Duration::from_millis(100));
    fs::write(&gate, "").expect("gate");
    let (status, err) = child.end();
    assert!(status.success(), "{err}");
    assert!(!mark.exists());
}

fn stale() {
    let (dir, mark) = place("stale");
    let gate = dir.join("gate");
    let mut child = Live::start::<false>("serve", &["--marker", text(&mark)]);
    appear(&mark);
    child.0.kill().expect("a crash");
    child.wait();
    assert!(mark.exists(), "a killed process leaves its marker");
    let args = ["--marker", text(&mark), "--gate", text(&gate)];
    let child = Live::start::<false>("late", &args);
    thread::sleep(time::Duration::from_millis(200));
    assert!(!mark.exists(), "the marker of the last run is gone");
    fs::write(&gate, "").expect("gate");
    appear(&mark);
    child.signal(TERM);
    assert!(child.end().0.success());
}

fn count() {
    for jobs in ["3", "5"] {
        let (status, out, err) = run("serve", &["--jobs", jobs]);
        assert_eq!((status.code(), out.as_str()), (Some(1), ""), "{err}");
        assert_eq!(err, "Error: 4 workers need 4 jobs\n");
    }
}

fn main() -> std::process::ExitCode {
    use clap::Parser as _;
    let args = Args::parse();
    if let Some(case) = args.case {
        return child(args, case);
    }
    stop();
    second::<false>();
    second::<true>();
    fail();
    whole();
    broken();
    finish();
    bound();
    all();
    early();
    slow();
    stale();
    count();
    std::process::ExitCode::SUCCESS
}
