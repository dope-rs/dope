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

    fn prepare<'a, 'd, ID: Identity + 'd, I: send::Source<'a>>(
        context: send::Context<'a, 'd, ID, Wire, send::Storage<'a, Buffer<16384>>>,
        plain: I,
        end: terminal::Send<'_, terminal::Error<'d, Wire>>,
    ) -> terminal::Processed<send::Prepared<'a, Self::Reclaim, impl send::raw::Payload<'a>>>
    where
        Wire: 'd,
        'd: 'a,
    {
        let (wire, send) = context.into_parts();
        if I::VECTORED
            && let Some((entered, release)) = &wire.waiting
            && release.hits() == 0
        {
            entered.hit();
            return end.output(send.buffer_wait());
        }
        end.output(buffer::prepare(send, plain))
    }

    fn close<'a, 'd, ID: Identity + 'd>(
        context: send::Context<'a, 'd, ID, Wire, send::Storage<'a, Buffer<16384>>>,
        end: terminal::Send<'_, terminal::Error<'d, Wire>>,
    ) -> terminal::Processed<send::Prepared<'a, Self::Reclaim, impl send::raw::Payload<'a>>>
    where
        Wire: 'd,
        'd: 'a,
    {
        let (wire, mut send) = context.into_parts();
        if let Some((entered, release)) = &wire.waiting
            && release.hits() == 0
        {
            entered.hit();
            return end.output(send.buffer_wait());
        }
        send.bytes.write_slice(BYE).expect("wire close bytes");
        end.output(send.buffered())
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
