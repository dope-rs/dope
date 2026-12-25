use crate::play;
use dope_sys::{
    kernel,
    ring::{self, soft},
    socket::{self, option},
};
use std::{marker, os::fd, ptr};

/// the played kernel takes the latest `Net` from this thread's `NEXT` slot once per mount
pub struct Engine<T = play::Enter> {
    net: play::Net,
    rows: Option<soft::Rows>,
    taker: marker::PhantomData<T>,
}

// SAFETY: both sides run on one thread, memory of an entry is used only until its return, `Drop` ends all of them
unsafe impl<T: play::Taker> ring::raw::Kernel for Engine<T> {
    const STAGE: i32 = 0;
    const AWAY: bool = T::AWAY;

    fn open(plan: &ring::Plan) -> Result<(Self, ring::raw::Queues), ring::Refuse> {
        use crate::play::{NEXT, kept::rows};
        let (rows, queues) = rows(plan).map_err(ring::Refuse::Memory)?;
        let net = NEXT.take().expect("Net before mount");
        net.0.borrow_mut().resize(plan.files.get() as usize);
        let engine = Self {
            net,
            rows: Some(rows),
            taker: marker::PhantomData,
        };
        Ok((engine, queues))
    }

    fn mono(&self) -> u64 {
        self.net.0.borrow().order.hour.0
    }

    fn enter(&mut self, count: u32, until: ring::raw::Until) -> Result<u32, kernel::Error> {
        let rows = self.rows.as_mut().expect("rows until the end");
        let mut state = self.net.0.borrow_mut();
        Ok(state.pass::<T>(count, until, rows))
    }

    fn is_whole(&self) -> bool {
        !self.net.0.borrow().spilt
    }

    fn install(&mut self, slot: u32, _: fd::BorrowedFd<'_>) -> Result<(), kernel::Error> {
        self.net.0.borrow_mut().open(slot);
        Ok(())
    }

    fn socket(
        &mut self,
        slot: u32,
        _: socket::Domain,
        _: &option::Values,
    ) -> Result<(), kernel::Error> {
        self.net.0.borrow_mut().open(slot);
        Ok(())
    }

    fn provide(
        &mut self,
        group: u16,
        count: ring::Depth,
    ) -> Result<ptr::NonNull<ring::raw::Buf>, kernel::Error> {
        self.net.0.borrow_mut().table(group, count)
    }
}

impl<T> Drop for Engine<T> {
    fn drop(&mut self) {
        self.net.0.borrow_mut().end();
        if let Some(rows) = self.rows.take() {
            use crate::play::kept::KEPT;
            KEPT.with_borrow_mut(|kept| kept.rings.push(rows));
        }
    }
}
