use crate::{
    conn,
    desk::{self, lanes},
    worker,
};
use dope::{queue, timer, wake};
use dope_sys::{kernel, ring};
use std::{convert, marker, mem, num, rc};

#[derive(Clone)]
pub enum Work {
    Read {
        file: rc::Rc<dope::file::File>,
        offset: u64,
        most: u32,
    },
    Write {
        file: rc::Rc<dope::file::File>,
        offset: u64,
    },
    Sync {
        file: rc::Rc<dope::file::File>,
        kind: dope_sys::file::Sync,
    },
    /// without a name: `dir` itself
    Open {
        dir: rc::Rc<dope::file::File>,
        name: Option<std::ffi::CString>,
        how: dope::file::How,
    },
    Link {
        file: rc::Rc<dope::file::File>,
        dir: rc::Rc<dope::file::File>,
        name: std::ffi::CString,
    },
    Unlink {
        dir: rc::Rc<dope::file::File>,
        name: std::ffi::CString,
    },
    Folder {
        dir: rc::Rc<dope::file::File>,
        name: std::ffi::CString,
        mode: u64,
    },
    /// from the first name to the second
    Rename {
        dir: rc::Rc<dope::file::File>,
        names: [std::ffi::CString; 2],
        kind: dope_sys::file::Rename,
    },
    /// a line for the worker's log
    Warn(String),
}

impl Work {
    pub const fn most(&self) -> u32 {
        match self {
            Self::Read { most, .. } => *most,
            _ => 0,
        }
    }
}

pub enum Reply {
    Count(u32),
    Done,
    File(dope::file::File),
}

pub trait Files:
    desk::Pool<
        Query = Work,
        Reply = Reply,
        Pin = convert::Infallible,
        Fault: From<dope_sys::file::Open>,
    >
{
    fn room(jobs: num::NonZeroU32) -> Result<queue::Room, kernel::Error> {
        use crate::conn::Rooms;
        let size = (2 * Self::UP).max(Self::MOST as usize);
        Rooms::windows(jobs.saturating_add((Self::UP != 0) as u32), size)
    }
}

impl<U> Files for U where
    U: desk::Pool<
            Query = Work,
            Reply = Reply,
            Pin = convert::Infallible,
            Fault: From<dope_sys::file::Open>,
        >
{
}

type Job<'d> = dope::file::Job<queue::Loan<'d, (), queue::Page<'d>>>;

pub struct Disk<'d, U: Files, H, N, I = ()> {
    jobs: queue::Lane<'d, conn::At<N>, Job<'d>>,
    lanes: Vec<(desk::Lane<'d, U>, Option<desk::Tag<'d, U>>)>,
    free: Vec<queue::Loan<'d, conn::At<N>, Job<'d>>>,
    host: marker::PhantomData<(H, I)>,
}

impl<'d, U: Files, H, N, I> worker::Wide for Disk<'d, U, H, N, I> {
    type Own = Disk<'d, U, H, worker::Zero, I>;
    const WIDTH: u8 = 1;
}

impl<'d, U: Files, H: desk::Lend<'d, U, I>, N: worker::Nat, I> Disk<'d, U, H, N, I> {
    /// needs a desk of one group without lanes, a page for each job and one for notes
    pub fn new(
        depth: num::NonZeroU32,
        lease: queue::Lease<'d, conn::At<N>>,
        jobs: &'d mut [mem::MaybeUninit<Job<'d>>],
        mut pages: queue::Loans<'d, conn::Gate<N>, queue::Page<'d>, queue::Pages<'d>>,
        host: &mut H,
    ) -> Result<Self, conn::Miss> {
        const { assert!(U::DEPTH == 1 && !U::ENDLESS) }
        let desk = host.desk();
        let (Some(group), None, None) =
            (desk.group(0), desk.group(1), desk.lanes.crews.rows.key(0))
        else {
            return Err(conn::Miss::Field);
        };
        let sheet = 2 * U::UP;
        if U::UP != 0 {
            use crate::desk::asks::Bytes;
            let page = pages.next().ok_or(conn::Miss::Field)?;
            if page.size() < sheet {
                return Err(conn::Miss::Field);
            }
            desk.asks.sheet.page.bytes = Bytes::Lent(page.into_bytes());
        }
        let depth = depth.get() as usize;
        let slots = jobs.get_mut(..depth).ok_or(conn::Miss::Field)?;
        let (jobs, rows) = lease.lane(slots, pages.map(|page| dope::file::Job::new(page.hide())));
        let mut free = Vec::with_capacity(depth);
        free.extend(rows);
        if free.len() != depth {
            return Err(conn::Miss::Field);
        }
        if free.iter().any(|job| job.memory.size() < sheet) {
            return Err(conn::Miss::Field);
        }
        Ok(Self {
            jobs,
            lanes: (0..depth)
                .map(|_row| (desk.lanes.crews.hire(group), None))
                .collect(),
            free,
            host: marker::PhantomData,
        })
    }

    fn finish(
        &mut self,
        desk: &mut desk::Desk<'d, U>,
        mut job: queue::Loan<'d, conn::At<N>, Job<'d>>,
        result: Result<Reply, U::Fault>,
    ) {
        let lane = self.jobs.index(&job);
        job.file = None;
        job.dir = None;
        let (own, tag) = &mut self.lanes[lane as usize];
        let (at, Some(tag)) = (own.at, tag.take()) else {
            kernel::raw::Native::invalid(format_args!("disk order {lane}"))
        };
        match result {
            Err(fault) => tag.fail(desk, fault),
            Ok(Reply::Count(n)) if n != 0 => {
                use crate::io::Input;
                let len = n as usize;
                job.memory.space().land(len);
                let mut start = 0;
                let mut input = Input::new(job.memory.get_mut(), &mut start);
                if tag.open(desk).part(&mut input, len).is_err() {
                    kernel::raw::Native::invalid(format_args!("disk read {n}"))
                }
                tag.done(desk, Reply::Count(n));
                let window = &mut desk.lanes.crews.rows[at].window;
                match window.lend(lanes::Rx::File(job.hide())) {
                    None => {}
                    Some(lanes::Rx::File(row)) => self.free.push(self.jobs.show(row).0),
                    _ => kernel::raw::Native::invalid(format_args!("disk loan {lane}")),
                }
                return;
            }
            Ok(reply) => tag.done(desk, reply),
        }
        self.free.push(job);
    }
}

impl<'d, U: Files, H: desk::Lend<'d, U, I>, N: worker::Nat, I> worker::Kinds<'d, N>
    for Disk<'d, U, H, N, I>
{
    type Host = H;

    fn call<K: ring::raw::Kernel>(
        &mut self,
        _: timer::Tick,
        host: &mut H,
        ring: &mut queue::Ring<'d, K>,
        _: &'d wake::Bell,
    ) {
        use dope::queue::One;
        let desk = host.desk();
        let all = &mut desk.lanes;
        while let Some((lane, _)) = all.crews.returned(&mut all.wants) {
            let lane = all.crews.key(lane);
            if let Some(lanes::Rx::File(row)) = all.crews.rows[lane].window.home() {
                self.free.push(self.jobs.show(row).0);
            }
        }
        while desk.lanes.crews.is_waiting()
            && let Ok(slots) = ring.room::<One>()
            && let Some(mut job) = self.free.pop()
        {
            let lane = self.jobs.index(&job);
            let (at, tag) = &mut self.lanes[lane as usize];
            let Some(pull) = at.first(desk) else {
                kernel::raw::Native::invalid(format_args!("disk question {lane}"))
            };
            let (own, work) = pull.land(&mut job.memory);
            *tag = Some(own);
            match work {
                Work::Read { file, offset, most } => {
                    job.file = Some(file);
                    job.offset = offset;
                    job.memory.restart(0);
                    let _ = job.submit::<dope::file::Read, _>(slots, most);
                }
                Work::Sync { file, kind } => {
                    job.file = Some(file);
                    let _ = job.submit::<dope::file::Sync, _>(slots, kind);
                }
                Work::Write { file, offset } => {
                    job.file = Some(file);
                    job.offset = offset;
                    job.done = 0;
                    let _ = job.submit::<dope::file::Write, _>(slots, ());
                }
                Work::Warn(line) => {
                    use crate::log::Log as _;
                    H::Log::warn(format_args!("{line}"));
                    self.finish(desk, job, Ok(Reply::Done));
                }
                Work::Rename { dir, names, kind } => {
                    job.dir = Some(dir);
                    job.names = names.map(Some);
                    let _ = job.submit::<dope::file::Rename, _>(slots, kind);
                }
                Work::Open { dir, name, how } => {
                    job.dir = Some(dir);
                    job.names[0] = name;
                    job.how = how;
                    let _ = job.submit::<dope::file::Open, _>(slots, ());
                }
                Work::Link { file, dir, name } => {
                    job.file = Some(file);
                    job.dir = Some(dir);
                    job.names[0] = Some(name);
                    let _ = job.submit::<dope::file::Link, _>(slots, ());
                }
                Work::Unlink { dir, name } => {
                    job.dir = Some(dir);
                    job.names[0] = Some(name);
                    let _ = job.submit::<dope::file::Unlink, _>(slots, ());
                }
                Work::Folder { dir, name, mode } => {
                    job.dir = Some(dir);
                    job.names[0] = Some(name);
                    let _ = job.submit::<dope::file::Folder, _>(slots, mode);
                }
            }
        }
    }

    fn land<R: ring::raw::Kernel>(
        &mut self,
        batch: &mut worker::Batch<'_, 'd, R>,
        _: timer::Tick,
        host: &mut H,
        _: &'d wake::Bell,
    ) -> worker::Run {
        let mut run = worker::Run::None;
        loop {
            let (job, result) = if let Some((receipt, _)) =
                batch.once::<conn::At<N>, dope::file::Read>()
            {
                let (job, result, _) = self.jobs.settle(receipt);
                (
                    job,
                    result
                        .map(Reply::Count)
                        .map_err(dope_sys::file::Open::Failed),
                )
            } else if let Some((receipt, slots)) = batch.once::<conn::At<N>, dope::file::Write>() {
                run = worker::Run::Some;
                let (mut job, result, _) = self.jobs.settle(receipt);
                if let Ok(n) = result {
                    job.done += n as usize;
                    if job.done < job.memory.rest().len() {
                        if n == 0 || job.offset.checked_add(job.done as u64).is_none() {
                            self.finish(host.desk(), job, Err(crate::desk::Miss::Lost.into()));
                        } else {
                            let _ = job.submit::<dope::file::Write, _>(slots, ());
                        }
                        continue;
                    }
                }
                (
                    job,
                    result
                        .map(|_count| Reply::Done)
                        .map_err(dope_sys::file::Open::Failed),
                )
            } else if let Some((receipt, _)) = batch.once::<conn::At<N>, dope::file::Sync>() {
                let (job, result, _) = self.jobs.settle(receipt);
                (
                    job,
                    result
                        .map(|()| Reply::Done)
                        .map_err(dope_sys::file::Open::Failed),
                )
            } else if let Some((receipt, _)) = batch.once::<conn::At<N>, dope::file::Open>() {
                let (job, result, _) = self.jobs.settle(receipt);
                (job, result.map(Reply::File))
            } else if let Some((receipt, _)) = batch.once::<conn::At<N>, dope::file::Rename>() {
                let (job, result, _) = self.jobs.settle(receipt);
                (job, result.map(|()| Reply::Done))
            } else if let Some((receipt, _)) = batch.once::<conn::At<N>, dope::file::Link>() {
                let (job, result, _) = self.jobs.settle(receipt);
                (job, result.map(|()| Reply::Done))
            } else if let Some((receipt, _)) = batch.once::<conn::At<N>, dope::file::Unlink>() {
                let (job, result, _) = self.jobs.settle(receipt);
                let result = result.map(|()| Reply::Done);
                (job, result.map_err(dope_sys::file::Open::from))
            } else if let Some((receipt, _)) = batch.once::<conn::At<N>, dope::file::Folder>() {
                let (job, result, _) = self.jobs.settle(receipt);
                (job, result.map(|()| Reply::Done))
            } else {
                return run;
            };
            self.finish(host.desk(), job, result.map_err(U::Fault::from));
            run = worker::Run::Some;
        }
    }

    fn rest(&mut self, _: timer::Tick, host: &mut H) -> timer::Due {
        let desk = host.desk();
        let all = &desk.lanes;
        let free = !self.free.is_empty() || !all.wants.as_ref().returned.is_empty();
        if all.crews.is_waiting() && free {
            timer::Due::PAST
        } else {
            timer::Due::NONE
        }
    }
}
