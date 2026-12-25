//! one process, one worker per core: start, signals, end

use dope::random;
use dope_sys::{kernel, thread::affinity};
use std::{error, fmt, io, num, thread};

mod blocked;
mod marker;
mod notify;
mod ready;
mod seat;
mod share;

pub use blocked::Blocked;
pub use marker::Marker;
pub use notify::Notify;
pub use ready::Ready;
pub use seat::Seat;
pub use share::Share;

/// the work of one worker, as in the example of [`Process`]; its error needs `Display`
///
/// ```compile_fail,E0277
/// use dope_runtime::{Job, Seat};
///
/// #[derive(Debug)]
/// struct Mute;
///
/// struct Work;
///
/// impl Job for Work {
///     type Error = Mute;
///
///     fn run(self, _: Seat<'_>) -> Result<(), Mute> {
///         Err(Mute)
///     }
/// }
/// ```
pub trait Job: Send {
    /// printed to stderr before the process exits
    type Error: fmt::Display;

    fn run(self, seat: Seat<'_>) -> Result<(), Self::Error>;
}

/// why the workers cannot be placed
#[derive(Debug)]
pub enum Invalid {
    Empty,
    Repeat(affinity::Cpu),
    Affinity(affinity::Error),
    Workers {
        wanted: num::NonZeroUsize,
        limit: usize,
    },
}

impl fmt::Display for Invalid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => f.write_str("there is no CPU for a worker"),
            Self::Repeat(cpu) => write!(f, "CPU {cpu} is named twice"),
            Self::Affinity(cause) => cause.fmt(f),
            Self::Workers { wanted, limit } => write!(
                f,
                "{wanted} workers are wanted, this process may use {limit} CPUs"
            ),
        }
    }
}

impl error::Error for Invalid {}

/// why the process did not start
#[derive(Debug)]
pub enum Start {
    Seed(kernel::Error),
    Stop(io::Error),
    Pipe(io::Error),
    Jobs(num::NonZeroUsize),
}

impl fmt::Display for Start {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Seed(cause) => write!(f, "the kernel gives no random bytes: {cause}"),
            Self::Stop(cause) => write!(f, "cannot wait for a signal: {cause}"),
            Self::Pipe(cause) => write!(f, "no pipe to the workers: {cause}"),
            Self::Jobs(count) => write!(f, "{count} workers need {count} jobs"),
        }
    }
}

impl error::Error for Start {}

/// the CPUs of a process, one for each worker
///
/// ```no_run
/// use dope_runtime::{Job, Process, Seat};
/// use std::{fs, io, path::PathBuf};
///
/// #[derive(Clone)]
/// struct Count<'a>(&'a [PathBuf]);
///
/// impl Job for Count<'_> {
///     type Error = io::Error;
///
///     fn run(self, seat: Seat<'_>) -> io::Result<()> {
///         for path in &self.0[seat.share.of(self.0.len())] {
///             println!("{} {}", fs::read_to_string(path)?.lines().count(), path.display());
///         }
///         Ok(())
///     }
/// }
///
/// let files: Vec<_> = fs::read_dir("logs")?.map(|file| Ok(file?.path())).collect::<io::Result<_>>()?;
/// let process = Process::current(None)?;
/// let jobs = vec![Count(&files); process.count().get()];
/// process.run(jobs, ())?;
/// # Ok::<_, Box<dyn std::error::Error>>(())
/// ```
///
/// a function is no `Job`
///
/// ```compile_fail,E0277
/// use dope_runtime::{Job, Process};
///
/// fn start(process: Process, jobs: [Option<fn()>; 2]) {
///     let _ = process.run(jobs, ());
/// }
/// ```
pub struct Process {
    head: Option<affinity::Cpu>,
    tail: Vec<affinity::Cpu>,
}

impl Process {
    /// one unpinned worker, for a program that shares its CPUs
    pub const fn loose() -> Self {
        Self {
            head: None,
            tail: Vec::new(),
        }
    }

    /// one worker for each CPU of this thread, or `workers` of them
    pub fn current(workers: Option<num::NonZeroUsize>) -> Result<Self, Invalid> {
        use dope::native::Host;
        use dope_sys::thread::Thread as _;
        let mut cpus = Host::current().map_err(Invalid::Affinity)?;
        let limit = cpus.len();
        let count = match workers {
            Some(n) if n.get() > limit => {
                return Err(Invalid::Workers { wanted: n, limit });
            }
            Some(n) => n.get(),
            None => limit,
        };
        let head = cpus.next().ok_or(Invalid::Empty)?;
        let tail = cpus.take(count - 1).collect();
        Ok(Self {
            head: Some(head),
            tail,
        })
    }

    pub fn pinned(cpus: impl IntoIterator<Item = affinity::Cpu>) -> Result<Self, Invalid> {
        use dope_sys::thread::affinity::Mask;
        let mut cpus = cpus.into_iter();
        let head = cpus.next().ok_or(Invalid::Empty)?;
        let mut seen = Mask::single(head);
        let tail: Result<_, _> = cpus.map(|cpu| seen.insert(cpu)).collect();
        Ok(Self {
            head: Some(head),
            tail: tail.map_err(Invalid::Repeat)?,
        })
    }

    pub fn count(&self) -> num::NonZeroUsize {
        num::NonZeroUsize::MIN.saturating_add(self.tail.len())
    }

    pub fn run<J: Job>(
        self,
        jobs: impl IntoIterator<Item = J>,
        notify: impl Notify,
    ) -> Result<(), Start> {
        use dope_sys::thread::Stop;
        use std::{io::pipe, iter::once};
        let count = self.count();
        let seed = random::Seed::new().map_err(Start::Seed)?;
        let (life, told) = pipe().map_err(Start::Pipe)?;
        let mut inputs = Vec::with_capacity(count.get());
        let mut jobs = jobs.into_iter();
        for _ in 0..self.tail.len() {
            let job = jobs.next().ok_or(Start::Jobs(count))?;
            inputs.push((job, told.try_clone().map_err(Start::Pipe)?));
        }
        inputs.push((jobs.next().ok_or(Start::Jobs(count))?, told));
        if jobs.next().is_some() {
            return Err(Start::Jobs(count));
        }
        drop(jobs);
        let stop = Stop::listen().map_err(Start::Stop)?;
        let main = Main {
            stop: &stop.end,
            life,
            left: count.get(),
            notify: Some(notify),
        };
        let seats = Share::all(count).zip(once(self.head).chain(self.tail.into_iter().map(Some)));
        thread::scope(|scope| {
            for ((share, cpu), (job, life)) in seats.zip(inputs) {
                use dope::random::Domain;
                let post = Post {
                    cpu,
                    share,
                    seed: seed.derive(Domain::new(*b"\0worker\0", share.index as u64)),
                    life,
                    stop: main.stop,
                    job,
                };
                let index = share.index;
                if let Err(cause) = begin(scope, || post.run()) {
                    end(format_args!("no thread for worker {index}: {cause}"));
                }
            }
            last(|| main.wait());
        });
        Ok(())
    }
}

/// a panic cannot unwind out of a C function, so it aborts the process
extern "C" fn last(work: impl FnOnce()) {
    work();
}

fn begin<'scope>(
    scope: &'scope thread::Scope<'scope, '_>,
    work: impl FnOnce() + Send + 'scope,
) -> io::Result<()> {
    use dope_sys::thread::STACK;
    use std::thread::Builder;
    let thread = Builder::new().stack_size(STACK.get());
    thread.spawn_scoped(scope, || last(work)).map(drop)
}

struct Post<'run, J> {
    /// `None`: not pinned
    cpu: Option<affinity::Cpu>,
    share: Share,
    seed: random::Seed,
    life: io::PipeWriter,
    stop: &'run io::PipeReader,
    job: J,
}

impl<J: Job> Post<'_, J> {
    fn run(self) {
        use dope::native::Host;
        use dope_sys::thread::{Thread as _, Worker};
        Worker(self.share.index as u32).begin();
        if let Some(cpu) = self.cpu
            && let Err(cause) = Host::bind(cpu)
        {
            end(cause);
        }
        let seat = Seat {
            share: self.share,
            seed: self.seed,
            ready: Ready::new(&self.life),
            stop: self.stop,
        };
        if let Err(cause) = self.job.run(seat) {
            end(cause);
        }
    }
}

struct Main<'run, N> {
    stop: &'run io::PipeReader,
    life: io::PipeReader,
    left: usize,
    notify: Option<N>,
}

impl<N: Notify> Main<'_, N> {
    /// returns when the last worker has ended
    fn wait(mut self) {
        use std::io::Read as _;
        loop {
            match self.life.read(&mut [0; 64]) {
                Ok(0) => return,
                Ok(told) => self.left -= told,
                Err(cause) => end(format_args!("cannot hear the workers: {cause}")),
            }
            if self.left == 0
                && let Some(notify) = self.notify.take()
                && !self.is_told()
                && let Err(cause) = notify.ready()
            {
                end(cause);
            }
        }
    }

    /// whether a signal came before all were ready
    fn is_told(&self) -> bool {
        use dope_sys::fd::poll::Entry;
        use std::{os::fd::AsFd as _, time::Duration};
        let mut stop = [Entry::readable(self.stop.as_fd())];
        match Entry::wait(&mut stop, Some(Duration::ZERO)) {
            Ok(told) => told.is_some(),
            Err(cause) => end(format_args!("cannot look for a signal: {cause}")),
        }
    }
}

/// ends the process with one line on stderr
#[cold]
fn end(cause: impl fmt::Display) -> ! {
    use dope_sys::fd::Output;
    use std::process::exit;
    let text = format!("Error: {cause}\n");
    let _ = Output::Stderr.offer(text.as_bytes());
    exit(1)
}
