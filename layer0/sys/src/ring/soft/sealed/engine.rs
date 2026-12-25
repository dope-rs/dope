use crate::{
    kernel,
    ring::{
        self,
        soft::{
            self,
            sealed::{file, task},
        },
    },
    socket::{self, option},
};
use std::{collections, os::fd, ptr};

const SPACE: usize = 1 << 16;

/// a ring emulated with plain system calls
pub struct Engine<P> {
    rows: soft::Rows,
    late: collections::VecDeque<ring::raw::Return>,
    files: Box<[Option<file::File>]>,
    /// who waits on descriptors that are not in `files`
    plain: collections::BTreeMap<u32, file::Waits>,
    tables: Box<[Option<soft::Reader>]>,
    space: Box<[u8]>,
    posix: P,
}

fn quiet(file: fd::BorrowedFd<'_>) -> Result<(), kernel::Error> {
    use libc::{SO_TYPE, SOL_SOCKET};
    match option::Kind::read(file, SOL_SOCKET, SO_TYPE) {
        Ok(_) => crate::Nonblock::join(file),
        Err(kernel::Error::ENOTSOCK) => Ok(()),
        Err(cause) => Err(cause),
    }
}

// SAFETY: one thread runs both sides, and nothing lent is touched after its return
unsafe impl<P: soft::Posix> ring::raw::Kernel for Engine<P> {
    const STAGE: i32 = P::STAGE;
    const AWAY: bool = false;

    fn unblock(file: fd::BorrowedFd<'_>) {
        // no pipe, socket or tun refuses it
        let _ = crate::Nonblock::join(file);
    }

    fn open(plan: &ring::Plan) -> Result<(Self, ring::raw::Queues), crate::ring::Refuse> {
        let (rows, queues) = soft::Rows::open(plan).map_err(crate::ring::Refuse::Memory)?;
        let ring = Self {
            rows,
            late: collections::VecDeque::new(),
            files: (0..plan.files.get()).map(|_place| None).collect(),
            plain: collections::BTreeMap::new(),
            tables: (0..=u8::MAX).map(|_group| None).collect(),
            space: vec![0; SPACE].into(),
            posix: P::new()?,
        };
        Ok((ring, queues))
    }

    fn enter(&mut self, count: u32, until: ring::raw::Until) -> Result<u32, kernel::Error> {
        for _ in 0..count {
            let Some(taken) = self.rows.next() else {
                kernel::raw::Native::invalid(format_args!("ring entry"));
            };
            if let Some(task) = self.step(taken.into()) {
                self.hold(task, false);
            }
        }
        self.flush();
        if !matches!(until, ring::raw::Until::Taken) {
            self.turn(until)?;
        }
        Ok(count)
    }

    fn is_whole(&self) -> bool {
        self.late.is_empty()
    }

    fn install(&mut self, slot: u32, file: fd::BorrowedFd<'_>) -> Result<(), kernel::Error> {
        use crate::Cloexec;
        self.place(slot, Cloexec::dup(file)?)
    }

    fn socket(
        &mut self,
        slot: u32,
        domain: socket::Domain,
        options: &option::Values,
    ) -> Result<(), kernel::Error> {
        use crate::socket::Prepare as _;
        self.place(slot, P::Host::stream(domain, options)?)
    }

    fn provide(
        &mut self,
        group: u16,
        count: ring::Depth,
    ) -> Result<ptr::NonNull<ring::raw::Buf>, kernel::Error> {
        let Some(place) = self.tables.get_mut(usize::from(group)) else {
            return Err(kernel::Error::EINVAL);
        };
        Ok(place.insert(soft::Reader::reserve(count)?).base())
    }
}

impl<P: soft::Posix> Engine<P> {
    fn place(&mut self, slot: u32, file: fd::OwnedFd) -> Result<(), kernel::Error> {
        use std::os::fd::AsFd as _;
        quiet(file.as_fd())?;
        let Some(place) = self.files.get_mut(slot as usize) else {
            return Err(kernel::Error::EINVAL);
        };
        *place = Some(file.into());
        Ok(())
    }

    fn tell(&mut self, row: Option<ring::raw::Return>) {
        if let Some(row) = row
            && (!self.late.is_empty() || self.rows.answer(row).is_err())
        {
            self.late.push_back(row);
        }
    }

    fn flush(&mut self) {
        while let Some(&row) = self.late.front()
            && self.rows.answer(row).is_ok()
        {
            self.late.pop_front();
        }
    }

    fn turn(&mut self, until: ring::raw::Until) -> Result<(), kernel::Error> {
        use crate::ring::soft::{MOST, calls::left};
        let is_idle = self.late.is_empty() && self.rows.is_read();
        let limit = match until {
            ring::raw::Until::Event if is_idle => None,
            ring::raw::Until::At(due) if is_idle => Some(left(due)),
            _ => {
                use std::time::Duration;
                Some(Duration::ZERO)
            }
        };
        let mut found = [(0, soft::Way::In); MOST];
        for &(word, way) in self.posix.wait(limit, &mut found)? {
            self.resume(word, way);
        }
        self.flush();
        Ok(())
    }

    /// returns the task if it has to wait
    fn step(&mut self, mut task: task::Task) -> Option<task::Task> {
        loop {
            let done = self.run(&mut task);
            if let Err(kernel::Error::EAGAIN) = done
                && task.way().is_some()
            {
                return Some(task);
            }
            let (row, rest) = task.answer(done);
            self.tell(row);
            task = rest?;
        }
    }

    fn hold(&mut self, mut task: task::Task, again: bool) {
        let (word, way) = (task.word(), task.way());
        let place = match task.taken.call() {
            Ok(soft::Call::Disk(own, _)) => Some((own, self.plain.entry(word).or_default())),
            _ => match self.files.get_mut(word as usize) {
                Some(Some(file)) => file.line(),
                _ => None,
            },
        };
        let (Some(way), Some((own, waits))) = (way, place) else {
            kernel::raw::Native::invalid(format_args!("ring entry of {word:#x} cannot wait"));
        };
        let waits = &mut waits[way as usize];
        if again || waits.is_empty() {
            self.posix.arm(own, way, word);
        }
        if again {
            waits.push_front(task);
        } else {
            waits.push_back(task);
        }
    }

    fn resume(&mut self, word: u32, way: soft::Way) {
        while let Some(task) = self.first(word, way) {
            if let Some(task) = self.step(task) {
                self.hold(task, true);
                return;
            }
        }
    }

    /// whoever has waited there longest
    fn first(&mut self, word: u32, way: soft::Way) -> Option<task::Task> {
        let waits = match self.files.get_mut(word as usize) {
            Some(file) => &mut file.as_mut()?.waits,
            None => self.plain.get_mut(&word)?,
        };
        waits[way as usize].pop_front()
    }

    fn end(&mut self, slot: u32, cause: kernel::Error) {
        if let Some(Some(file)) = self.files.get_mut(slot as usize) {
            use std::mem::take;
            for task in take(&mut file.waits).into_iter().flatten() {
                self.tell(task.answer(Err(cause)).0);
            }
        }
    }

    /// ends the request of this word if it waits on a descriptor that no table holds
    fn cancel(&mut self, word: u64) -> Result<(u32, u32), kernel::Error> {
        for waits in self.plain.values_mut().flatten() {
            if let Some(at) = waits.iter().position(|task| task.asks() == word)
                && let Some(task) = waits.remove(at)
            {
                let (row, _) = task.answer(Err(kernel::Error::ECANCELED));
                self.tell(row);
                return Ok((0, 0));
            }
        }
        Err(kernel::Error::ENOENT)
    }

    fn close(&mut self, slot: u32) -> Result<(u32, u32), kernel::Error> {
        let file = self.files.get_mut(slot as usize).and_then(Option::take);
        let file = file.ok_or(kernel::Error::Closed)?;
        let left = file.waits.iter().flatten().count();
        if left != 0 {
            kernel::raw::Native::invalid(format_args!("file closed under {left} entries"));
        }
        Ok((0, 0))
    }

    fn run(&mut self, task: &mut task::Task) -> Result<(u32, u32), kernel::Error> {
        use crate::ring::{
            raw::{Entry, FIRST},
            soft::{
                Flow,
                calls::{append, disk, ready, receive, send},
            },
        };
        let entry = Entry::from(&task.taken);
        let (slot, flow) = match task.taken.call()? {
            soft::Call::Cancel(word) => return self.cancel(word),
            soft::Call::Close(slot) => return self.close(slot),
            soft::Call::Disk(own, call) => return Ok((disk::<P>(own, call)?, 0)),
            soft::Call::Flow(slot, flow) => (slot, flow),
        };
        let own = file::File::find(&self.files, slot)?;
        if entry.priority & FIRST != 0 {
            use libc::POLLIN;
            ready(own, POLLIN)?;
        }
        let table = self.tables.get_mut(usize::from(entry.group));
        let table = table.and_then(Option::as_mut);
        let count = match flow {
            Flow::Recv(room) => receive(own, room)?,
            Flow::Pick(most) => {
                let page = table.and_then(|table| table.pick(most));
                let page = page.ok_or(kernel::Error::ENOBUFS)?;
                let count = receive(own, &mut *page.room)?;
                if count == 0 {
                    return Ok((0, 0));
                }
                return Ok((count, task.taken.advance(page.land(), count)));
            }
            Flow::Listen => {
                use crate::ring::soft::calls::listen;
                let page = table.and_then(|table| table.pick(0));
                let page = page.ok_or(kernel::Error::ENOBUFS)?;
                let count = listen(own, &mut self.space, &mut *page.room)?;
                return Ok((count, task.taken.advance(page.land(), count)));
            }
            Flow::Send(bytes) => send(own, bytes, None)?,
            Flow::Mail(message) => {
                let view = message.view()?;
                if let (Some(to), Some(width)) = (view.to, view.width) {
                    use crate::ring::soft::calls::train;
                    let to = (to, width);
                    train(own, to, view.parts, &mut self.space, &mut task.done)?
                } else {
                    message.send(own)?.get()
                }
            }
            Flow::Write(bytes) => append(own, bytes)?,
            Flow::Poll(events) => {
                ready(own, events)?;
                1
            }
            // buffers stay as the system has them
            Flow::Option(..) | Flow::Untaken => 0,
            Flow::Shut(how) => {
                use crate::socket::How;
                let done = how.shutdown(own);
                if how == How::Both {
                    for way in [soft::Way::In, soft::Way::Out] {
                        self.resume(slot, way);
                    }
                    self.end(slot, kernel::Error::ECONNABORTED);
                }
                done?;
                0
            }
            Flow::Reset => {
                let done = option::Kind::reset(own);
                if let Some(Some(file)) = self.files.get_mut(slot as usize) {
                    file.own = None;
                }
                self.end(slot, kernel::Error::ECONNRESET);
                done?;
                0
            }
            Flow::Connect(to) => {
                use crate::ring::soft::calls::connect;
                connect(own, to)?;
                0
            }
            Flow::Accept(guest) => {
                use crate::socket::{Addr, addr::Internet};
                let (child, from) = P::accept(own)?;
                let from = from.as_ref().map(Internet::from);
                let name = from.as_ref().map(Internet::as_addr);
                let into = guest.into;
                guest.greet(name.as_ref().map_or(&[], Addr::as_bytes));
                self.place(into, child)?;
                0
            }
        };
        Ok((count, 0))
    }
}
