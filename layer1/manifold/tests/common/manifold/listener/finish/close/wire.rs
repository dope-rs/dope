use dope_core::driver::route::Identity;
use dope_manifold::network::wire;
use dope_manifold::network::wire::{failure, open, receive, send, terminal};
use dope_manifold::network::wire::receive::mode;
use dope_manifold::network::wire::send::reclaim;
use dope_test::harness::signals::{Gate, Progress as _};
use o3::buffer::write::Sink as _;

use crate::common::{Buffer, manifold::listener::finish::close::buffer};

pub const BYE: &[u8] = b"<<BYE>>";

#[derive(Clone, Default)]
pub struct Wire {
    waiting: Option<(Gate, Gate)>,
}

impl Wire {
    pub fn waiting(entered: Gate, release: Gate) -> Self {
        Self {
            waiting: Some((entered, release)),
        }
    }
}

pub struct Send;

impl send::Policy<Wire> for Send {
    type Reclaim = reclaim::OnSubmit;

    fn has_capacity<'w, 'd: 'w, ID: Identity + 'w>(runtime: &Wire) -> bool
    where
        Wire: 'w,
    {
        runtime
            .waiting
            .as_ref()
            .is_none_or(|(_, release)| release.hits() != 0)
    }

    fn send<'input, 'a, 'w: 'a, 'd: 'w + 'input, ID: Identity + 'w, I: send::Source<'input>>(
        mut ready: send::Ready<'a, 'w, 'd, ID, Wire>,
        plain: I,
        _: terminal::Send<'_, 'd, terminal::Error<'w, Wire>>,
    ) -> send::Handoff<Self::Reclaim>
    where
        Wire: 'w,
    {
        let (wire, store) = ready.parts();
        if I::VECTORED
            && let Some((entered, release)) = &wire.waiting
            && release.hits() == 0
        {
            entered.hit();
            return ready.waiting();
        }
        let mut input = send::progress::Input::new(plain);
        buffer::prepare(store, &mut input);
        ready.submit_transformed::<_, false>(input)
    }

    fn after_send<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        mut ready: send::Ready<'a, 'w, 'd, ID, Wire>,
        sent: send::Sent,
        _: terminal::Send<'_, 'd, terminal::Error<'w, Wire>>,
    ) -> (send::Progress, send::Availability)
    where
        Wire: 'w,
    {
        ready.completed(sent);
        (
            ready.submit_buffered::<false>(),
            send::Availability::Unchanged,
        )
    }

    fn settle<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        mut ready: send::Ready<'a, 'w, 'd, ID, Wire>,
        sent: send::Sent,
        _: Option<terminal::Drain<'_, 'w, Wire>>,
    ) -> (send::Progress, send::Availability)
    where
        Wire: 'w,
    {
        ready.completed(sent);
        let progress = if ready.is_discarded() {
            send::Progress::Discarded
        } else {
            ready.submit_buffered::<true>()
        };
        (progress, send::Availability::Unchanged)
    }

    fn flush<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        ready: send::Ready<'a, 'w, 'd, ID, Wire>,
        _: terminal::Send<'_, 'd, terminal::Error<'w, Wire>>,
    ) -> send::Progress
    where
        Wire: 'w,
    {
        ready.submit_buffered::<false>()
    }

    fn drain<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        ready: send::Ready<'a, 'w, 'd, ID, Wire>,
        _: Option<terminal::Drain<'_, 'w, Wire>>,
    ) -> send::Progress
    where
        Wire: 'w,
    {
        ready.submit_buffered::<true>()
    }

    fn close<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        mut ready: send::Seal<'a, 'w, 'd, ID, Wire>,
        _: terminal::Send<'_, 'd, terminal::Error<'w, Wire>>,
    ) -> send::Progress
    where
        Wire: 'w,
    {
        let (wire, store) = ready.parts();
        if let Some((entered, release)) = &wire.waiting
            && release.hits() == 0
        {
            entered.hit();
            return ready.wait();
        }
        store.bytes.write_slice(BYE).expect("wire close bytes");
        ready.submit_buffered::<false>()
    }
}

impl<'w, 'd: 'w, ID: Identity + 'w> open::Runtime<'w, 'd, Wire, ID> for Wire {
    fn try_open(&mut self) -> Result<Option<(Wire, Buffer<16384>)>, open::Error<'w, Wire>> {
        Ok(Some((self.clone(), Buffer::default())))
    }
}

impl wire::Spec for Wire {
    type Connection<'d, ID: Identity + 'd>
        = Self
    where
        Self: 'd;
    type Storage<ID: Identity> = ();
    type Binding<'d, ID: Identity + 'd>
        = Self
    where
        Self: 'd;
    type Runtime<'w, 'd, ID: Identity + 'w>
        = Self
    where
        Self: 'w,
        'd: 'w;
    type SendStorage<'d>
        = Buffer<16384>
    where
        Self: 'd;
    type OpenFailure = failure::Never;
    type TerminalFailure = failure::Never;
    type Bootstrap = Wire;
    type Receive = receive::Transparent<mode::Disabled>;
    type Send = Send;
}
