use crate::{
    conn,
    desk::{self, lanes},
    worker,
};
use dope::{queue, socket, timer, wake};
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
    /// gives the open file a name, if nobody has it or in the place of another
    Link {
        file: rc::Rc<dope::file::File>,
        dir: rc::Rc<dope::file::File>,
        name: std::ffi::CString,
        kind: dope_sys::file::Rename,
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
    /// from the first name in its folder to the second in its own
    Rename {
        dirs: [rc::Rc<dope::file::File>; 2],
        names: [std::ffi::CString; 2],
        kind: dope_sys::file::Rename,
    },
    /// what lies under the name, a link not followed
    Facts {
        dir: rc::Rc<dope::file::File>,
        name: std::ffi::CString,
    },
    /// until the peer has a place for it
    Dial {
        file: rc::Rc<dope::file::File>,
        peer: socket::Peer,
    },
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
    Facts(Box<dope_sys::file::Facts>),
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

/// a request that waits for others, and might never end by itself
#[derive(Clone, Copy)]
enum Waits {
    Dial,
    Read,
}

/// how a file takes the place of another
#[derive(Clone, Copy)]
enum Swap {
    /// it lies there under a name for a moment
    Near,
    /// that name goes, for the other could not be replaced
    Goes(dope_sys::file::Open),
}

struct Lane<'d, U: Files> {
    own: desk::Lane<'d, U>,
    tag: Option<desk::Tag<'d, U>>,
    waits: Option<Waits>,
    swap: Option<Swap>,
}

pub struct Disk<'d, U: Files, H, N, I = ()> {
    jobs: queue::Lane<'d, conn::At<N>, Job<'d>>,
    lanes: Vec<Lane<'d, U>>,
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
                .map(|_row| Lane {
                    own: desk.lanes.crews.hire(group),
                    tag: None,
                    waits: None,
                    swap: None,
                })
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
        let Lane {
            own,
            tag,
            waits,
            swap,
        } = &mut self.lanes[lane as usize];
        (*waits, *swap) = (None, None);
        let (at, Some(tag)) = (own.at, tag.take()) else {
            kernel::raw::Native::invalid(format_args!("disk order {lane}"))
        };
        match result {
            Err(fault) => tag.fail(desk, fault),
            Ok(Reply::Count(n)) if n != 0 => {
                use crate::io::Input;
                let len = n as usize;
                job.memory.space().land(len);
                let mut input = Input::new(job.memory.get_mut(), 0);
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

    /// ends what waits for others and has nobody any more who waits for it
    #[cold]
    fn quit<K: ring::raw::Kernel>(
        &mut self,
        desk: &mut desk::Desk<'d, U>,
        ring: &mut queue::Ring<'d, K>,
    ) {
        for (index, lane) in (0..).zip(&mut self.lanes) {
            let Some(waits) = lane.waits else { continue };
            let Ok(slots) = ring.room::<queue::One>() else {
                desk.lanes.crews.is_left = true;
                return;
            };
            if lane.own.gone(desk).is_none() {
                continue;
            }
            let _ = match waits {
                Waits::Dial => self.jobs.cancel::<dope::file::Dial, _>(index, slots),
                Waits::Read => self.jobs.cancel::<dope::file::Read, _>(index, slots),
            };
        }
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
        use std::mem::take;
        let desk = host.desk();
        if take(&mut desk.lanes.crews.is_left) {
            self.quit(desk, ring);
        }
        let all = &mut desk.lanes;
        while let Some((lane, _)) = all.crews.returned(&mut all.wants) {
            let lane = all.crews.key(lane);
            if let Some(lanes::Rx::File(row)) = all.crews.rows[lane].window.home() {
                self.free.push(self.jobs.show(row).0);
            }
        }
        while desk.lanes.crews.is_waiting()
            && let Ok(slots) = ring.room::<queue::One>()
            && let Some(mut job) = self.free.pop()
        {
            let index = self.jobs.index(&job);
            let lane = &mut self.lanes[index as usize];
            let Some(pull) = lane.own.first(desk) else {
                kernel::raw::Native::invalid(format_args!("disk question {index}"))
            };
            let (own, work) = pull.land(&mut job.memory);
            lane.tag = Some(own);
            match work {
                Work::Read { file, offset, most } => {
                    use dope_sys::ring::raw::NOWHERE;
                    lane.waits = (offset == NOWHERE).then_some(Waits::Read);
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
                Work::Facts { dir, name } => {
                    use dope_sys::ring::raw::Stat;
                    job.with = dope::file::With::Facts(Stat::BLANK);
                    job.dir = Some(dir);
                    job.names[0] = Some(name);
                    let _ = job.submit::<dope::file::Look, _>(slots, ());
                }
                Work::Dial { file, peer } => {
                    lane.waits = Some(Waits::Dial);
                    job.file = Some(file);
                    job.with = dope::file::With::Peer(peer);
                    let _ = job.submit::<dope::file::Dial, _>(slots, ());
                }
                Work::Rename { dirs, names, kind } => {
                    let [from, to] = dirs;
                    job.file = Some(from);
                    job.dir = Some(to);
                    job.names = names.map(Some);
                    let _ = job.submit::<dope::file::Rename, _>(slots, kind);
                }
                Work::Open { dir, name, how } => {
                    job.dir = Some(dir);
                    job.names[0] = name;
                    job.with = dope::file::With::How(how);
                    let _ = job.submit::<dope::file::Open, _>(slots, ());
                }
                Work::Link {
                    file,
                    dir,
                    name,
                    kind,
                } => {
                    use dope_sys::file::Near;
                    job.file = Some(file);
                    job.dir = Some(dir);
                    job.names = match kind {
                        dope_sys::file::Rename::New => [Some(name), None],
                        dope_sys::file::Rename::Replace => match Near::new() {
                            Ok(near) => [Some(near.into()), Some(name)],
                            Err(cause) => {
                                let fault = dope_sys::file::Open::from(cause);
                                self.finish(desk, job, Err(fault.into()));
                                continue;
                            }
                        },
                    };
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
                        if n == 0 {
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
            } else if let Some((receipt, _)) = batch.once::<conn::At<N>, dope::file::Dial>() {
                let (job, result, _) = self.jobs.settle(receipt);
                (
                    job,
                    result
                        .map(|()| Reply::Done)
                        .map_err(dope_sys::file::Open::Failed),
                )
            } else if let Some((receipt, _)) = batch.once::<conn::At<N>, dope::file::Look>() {
                let (job, result, _) = self.jobs.settle(receipt);
                let result = match (result, &job.with) {
                    (Ok(()), dope::file::With::Facts(facts)) => {
                        Ok(Reply::Facts(Box::new(facts.into())))
                    }
                    (Ok(()), _) => kernel::raw::Native::invalid(format_args!("no facts")),
                    (Err(cause), _) => Err(cause.into()),
                };
                (job, result)
            } else if let Some((receipt, slots)) = batch.once::<conn::At<N>, dope::file::Rename>() {
                run = worker::Run::Some;
                let (job, result, _) = self.jobs.settle(receipt);
                let swap = &mut self.lanes[self.jobs.index(&job) as usize].swap;
                if let (Err(cause), Some(Swap::Near)) = (&result, &swap) {
                    *swap = Some(Swap::Goes(*cause));
                    let _ = job.submit::<dope::file::Unlink, _>(slots, ());
                    continue;
                }
                (job, result.map(|()| Reply::Done))
            } else if let Some((receipt, slots)) = batch.once::<conn::At<N>, dope::file::Link>() {
                run = worker::Run::Some;
                let (mut job, result, _) = self.jobs.settle(receipt);
                if result.is_ok() && job.names[1].is_some() {
                    self.lanes[self.jobs.index(&job) as usize].swap = Some(Swap::Near);
                    job.file = job.dir.clone();
                    let _ =
                        job.submit::<dope::file::Rename, _>(slots, dope_sys::file::Rename::Replace);
                    continue;
                }
                (job, result.map(|()| Reply::Done))
            } else if let Some((receipt, _)) = batch.once::<conn::At<N>, dope::file::Unlink>() {
                let (job, result, _) = self.jobs.settle(receipt);
                let swap = self.lanes[self.jobs.index(&job) as usize].swap;
                let result = match swap {
                    Some(Swap::Goes(cause)) => Err(cause),
                    _ => result
                        .map(|()| Reply::Done)
                        .map_err(dope_sys::file::Open::from),
                };
                (job, result)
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
