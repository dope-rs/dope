use {
    crate::common::Buffer,
    dope_core::{driver::route::Identity, io::transfer},
    dope_manifold::network::wire::{
        self, failure, open,
        receive::{self, mode},
        send::{self, progress, reclaim},
        terminal,
    },
    dope_test::harness::signals::{Gate, Progress as _},
    o3::buffer::write::Sink as _,
    std::task::Poll,
};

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
    type Reclaim = reclaim::OnSubmit;

    fn has_capacity<'w, 'd: 'w, ID: Identity + 'w>(runtime: &Self::Runtime<'w, 'd, ID>) -> bool
    where
        Self: 'w,
    {
        runtime
            .waiting
            .as_ref()
            .is_none_or(|(_, release)| release.hits() != 0)
    }

    fn encode<'input, 'w, ID: Identity + 'w, I: send::Source<'input>>(
        wire: &mut Self::Connection<'w, ID>,
        store: &mut Self::SendStorage<'w>,
        input: &mut progress::Input<'input, I>,
    ) -> Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        if !input.is_empty()
            && let Some((entered, release)) = &wire.waiting
            && release.hits() == 0
        {
            entered.hit();
            return Poll::Pending;
        }
        store.prepare(input);
        Poll::Ready(Ok(()))
    }

    fn after_send<'w, ID: Identity + 'w>(
        _: &mut Self::Connection<'w, ID>,
        store: &mut Self::SendStorage<'w>,
        sent: transfer::Len,
    ) -> (Result<(), terminal::Error<'w, Self>>, send::Availability)
    where
        Self: 'w,
    {
        send::Consume::consume_max(store, sent);
        (Ok(()), send::Availability::Unchanged)
    }

    fn settle_send<'w, ID: Identity + 'w>(
        _: &mut Self::Connection<'w, ID>,
        store: &mut Self::SendStorage<'w>,
        sent: transfer::Len,
        _: Option<terminal::Drain<'_, 'w, Self>>,
    ) -> (Poll<()>, send::Availability)
    where
        Self: 'w,
    {
        send::Consume::consume_max(store, sent);
        (Poll::Ready(()), send::Availability::Unchanged)
    }

    fn close_send<'w, ID: Identity + 'w>(
        wire: &mut Self::Connection<'w, ID>,
        store: &mut Self::SendStorage<'w>,
    ) -> Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        if let Some((entered, release)) = &wire.waiting
            && release.hits() == 0
        {
            entered.hit();
            return Poll::Pending;
        }
        assert!(store.bytes.write_slice(BYE).is_ok());
        Poll::Ready(Ok(()))
    }
}
