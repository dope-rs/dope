use crate::{notify, resource};
use dope::{queue, timer, wake};
use dope_manifold::{conn, worker};
use dope_sys::ring;
use std::{cell, io, marker, num, os::fd, pin, rc, task};

#[derive(Default)]
struct End {
    is_over: cell::Cell<bool>,
    line: notify::Notify,
}

/// tells when the process should stop
#[derive(Clone)]
pub struct Stop(rc::Rc<End>);

impl Stop {
    /// waits for the signal
    pub fn told(&self) -> Told<'_> {
        Told(&self.0.is_over, self.0.line.notified())
    }
}

#[must_use = "an operation does nothing unless it is awaited"]
pub struct Told<'a>(&'a cell::Cell<bool>, notify::Notified<'a>);

impl crate::Op for Told<'_> {
    type Output = ();

    fn poll(mut self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> task::Poll<()> {
        if self.0.get() {
            return task::Poll::Ready(());
        }
        pin::Pin::new(&mut self.1).poll(turn)
    }
}

impl resource::Resource for Stop {
    type Config<'a> = ();
    type Error = io::Error;
    type Store = Option<io::PipeReader>;
    type Bed<'d> = ();
    type Part<'d> = ();
    type Door<'d, I> = (fd::BorrowedFd<'d>, Self);
    type Asks<'d, I, const J: usize> = ();

    fn rows((): (), _: num::NonZeroUsize) -> Result<u32, resource::Few> {
        Ok(1)
    }

    fn open<'d, P, I>(
        (): (),
        _: resource::Site<'_, 'd, P>,
        store: &'d mut Self::Store,
        (): &'d mut (),
    ) -> Result<resource::Opened<'d, Self, I>, io::Error> {
        use dope_sys::thread;
        use std::os::fd::AsFd;
        let reader = AsFd::as_fd(store.insert(thread::Stop::listen()?));
        let stop = Self(rc::Rc::default());
        Ok(resource::Opened {
            handle: stop.clone(),
            part: (),
            door: (reader, stop),
        })
    }
}

pub struct Keeper<N, H>(Stop, marker::PhantomData<(N, H)>);

impl<'d, N: worker::Nat, H, I> resource::Mount<'d, N, H, I> for Stop {
    type Place = ();
    type Kinds = Keeper<N, H>;

    fn mount<K: ring::raw::Kernel>(
        (reader, stop): Self::Door<'d, I>,
        (): &'d mut (),
        ring: &mut queue::Ring<'d, K>,
        _: &mut H,
    ) -> Result<Self::Kinds, conn::Miss> {
        let slot = ring.files(1).ok_or(conn::Miss::Files)?.at(0);
        ring.install(slot, reader).map_err(conn::Miss::Pool)?;
        use dope::queue::One;
        let slots = ring.room::<One>().map_err(|_full| conn::Miss::Field)?;
        let _ = slots.ask::<queue::Poll, conn::At<N>>(slot, 0);
        Ok(Keeper(stop, marker::PhantomData))
    }
}

impl<N, H> worker::Wide for Keeper<N, H> {
    type Own = Keeper<worker::Zero, H>;
    const WIDTH: u8 = 1;
    const BELLS: wake::Size = wake::Size::NONE;
    const NEED: u32 = 0;
    const MORE: u32 = 0;
}

impl<'d, N: worker::Nat, H> worker::Kinds<'d, N> for Keeper<N, H> {
    type Host = H;

    fn land<R: ring::raw::Kernel>(
        &mut self,
        batch: &mut queue::Batch<'_, 'd, queue::Three, R>,
        _: timer::Tick,
        _: &mut H,
        _: &'d wake::Bell,
    ) -> worker::Run {
        let Some((receipt, _)) = batch.once::<conn::At<N>, queue::Poll>() else {
            return worker::Run::None;
        };
        let _ = receipt.read();
        let Stop(end) = &self.0;
        end.is_over.set(true);
        end.line.notify_waiters();
        worker::Run::Some
    }
}
