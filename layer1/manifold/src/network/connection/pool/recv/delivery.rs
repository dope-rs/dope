use std::marker;

use dope_core::{
    driver::{
        route::Identity,
        schedule::app::batch::Bound,
    },
    io::recv::Lease,
};
use o3::mem;
use receive::{batch, mode};
use slot::recv::Prepared;

use crate::{
    network::connection::{
        event,
        pool::recv::{self, input},
        slot,
    },
    network::wire::{
        self, receive,
        receive::{Chunk, mode::Disabled, reserve},
        terminal,
    },
};

/// Keeps a borrowed batch's lease and receipt until the batch is released.
#[repr(transparent)]
pub struct Backing<'d, R>((Lease<'d>, R));

/// One admitted receive event and its inseparable connection transaction.
pub struct Data<'a, 'w, 'd, ID: Identity + 'w, W: wire::Spec + 'w + 'd, M: input::Kind<W>, R = ()>
where
    'd: 'w,
{
    prepared: Prepared<'a, 'w, 'd, ID, W, M::Ingress>,
    rearm: recv::Rearm<'a, 'd, ID>,
    bytes: Lease<'d>,
    receipt: R,
    input: marker::PhantomData<M>,
}

pub(crate) fn discarded<'d, ID: Identity>(
    mut rearm: recv::Rearm<'_, 'd, ID>,
    arm: bool,
    finished: bool,
) -> event::ControlRecv {
    if arm {
        rearm.queue();
    }
    event::ControlRecv::Discarded { finished }
}

pub trait BorrowedData {}

impl BorrowedData for input::Borrowed {}
impl BorrowedData for input::Coupled {}

pub trait ScopedData {}

impl ScopedData for input::Scoped {}

pub trait Ownership<W: input::Execution>: mode::Credit {
    fn own<'a, 'w, 'd, ID: Identity + 'w, R>(
        data: Data<'a, 'w, 'd, ID, W, input::Retained, R>,
    ) -> Result<(Chunk<'w, 'd, W>, R), event::ControlRecv>
    where
        'd: 'w,
        W: 'w + 'd;
}

impl<W> Ownership<W> for mode::Disabled
where
    W: input::Execution,
    W::Receive: receive::Policy<W, Credit = Self>,
{
    fn own<'a, 'w, 'd, ID: Identity + 'w, R>(
        data: Data<'a, 'w, 'd, ID, W, input::Retained, R>,
    ) -> Result<(Chunk<'w, 'd, W>, R), event::ControlRecv>
    where
        'd: 'w,
        W: 'w + 'd,
    {
        Data::<ID, W, input::Retained, R>::scoped_with(
            data.prepared,
            data.rearm,
            data.bytes,
        )
        .map(|chunk| (chunk, data.receipt))
    }
}

impl<W> Ownership<W> for mode::Enabled
where
    W: input::Execution,
    W::Receive: receive::Policy<W, Credit = Self>,
    W::Retained: mode::Stored,
{
    fn own<'a, 'w, 'd, ID: Identity + 'w, R>(
        data: Data<'a, 'w, 'd, ID, W, input::Retained, R>,
    ) -> Result<(Chunk<'w, 'd, W>, R), event::ControlRecv>
    where
        'd: 'w,
        W: 'w + 'd,
    {
        let Data {
            mut prepared,
            mut rearm,
            mut bytes,
            receipt,
            input: marker::PhantomData,
        } = data;
        let (remaining, finished) = prepared.discard(&mut bytes);
        if remaining.is_zero() {
            let arm = prepared.needs_rearm;
            drop(bytes);
            drop(prepared);
            return Err(discarded(rearm, arm, finished));
        }
        let credit = match <W::Retained as mode::Stored>::arm(
            prepared.credit,
            rearm.key().target().dispatch(),
            prepared.engine.ready_handle().target(),
        ) {
            Ok(credit) => credit,
            Err(cause) => {
                let control = slot::Control::Credit {
                    cause,
                    needs_rearm: prepared.needs_rearm,
                };
                drop(bytes);
                drop(prepared);
                return Err(
                    Data::<ID, W, input::Retained, R>::control(rearm, control),
                );
            }
        };
        let read = <W::Receive as receive::Policy<W>>::read_lease::<ID>(
            prepared.transaction,
            bytes,
            prepared.end,
        )
        .map(|cursor| cursor.map(Chunk::from_raw));
        let (item, captured) = read.into_parts();
        Prepared::<ID, W, W::Retained>::capture(
            prepared.engine,
            &mut prepared.needs_rearm,
            captured,
        );
        match item {
            Some(cursor) => {
                prepared.engine.operations.recv.pause();
                prepared.needs_rearm |= prepared.engine.operations.recv.has_cancel();
                let chunk = cursor.retain(credit.claim().into_return());
                if prepared.needs_rearm {
                    rearm.queue();
                }
                Ok((chunk, receipt))
            }
            None => {
                credit.cancel();
                if prepared.needs_rearm {
                    rearm.queue();
                }
                Err(event::ControlRecv::NoChunk)
            }
        }
    }
}

impl<'a, 'w, 'd, ID: Identity + 'w, W, M, R> Data<'a, 'w, 'd, ID, W, M, R>
where
    'd: 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Kind<W>,
{
    pub(crate) fn ready(
        engine: &'a mut slot::Engine<'d, ID, W>,
        end: terminal::Both<'a, terminal::Error<'w, W>>,
        transaction: <<W::Receive as receive::Policy<W>>::Reserve as reserve::Kind<W>>::Transaction<
            'a, 'w, 'd, ID,
        >,
        credit: <M::Ingress as mode::Flag>::Binding<'a, 'd, ID>,
        needs_rearm: bool,
        rearm: recv::Rearm<'a, 'd, ID>,
        event: event::Data<'d, R>,
    ) -> Self {
        let (bytes, receipt) = event.into_lease();
        Self {
            prepared: Prepared {
                engine,
                end,
                transaction,
                credit,
                needs_rearm,
            },
            rearm,
            bytes,
            receipt,
            input: marker::PhantomData,
        }
    }

    fn scoped_with(
        mut prepared: Prepared<'a, 'w, 'd, ID, W, M::Ingress>,
        mut rearm: recv::Rearm<'_, 'd, ID>,
        mut bytes: Lease<'d>,
    ) -> Result<Chunk<'w, 'd, W, Disabled>, event::ControlRecv> {
        let (remaining, finished) = prepared.discard(&mut bytes);
        if remaining.is_zero() {
            let arm = prepared.needs_rearm;
            drop(bytes);
            drop(prepared);
            return Err(discarded(rearm, arm, finished));
        }
        let read = <W::Receive as receive::Policy<W>>::read_lease::<ID>(
            prepared.transaction,
            bytes,
            prepared.end,
        )
        .map(|cursor| cursor.map(Chunk::from_raw));
        let (item, captured) = read.into_parts();
        Prepared::<ID, W, M::Ingress>::capture(
            prepared.engine,
            &mut prepared.needs_rearm,
            captured,
        );
        if prepared.needs_rearm {
            rearm.queue();
        }
        item.ok_or(event::ControlRecv::NoChunk)
    }

    pub(in crate::network::connection) fn control(
        mut rearm: recv::Rearm<'_, 'd, ID>,
        ctl: slot::Control,
    ) -> event::ControlRecv {
        match ctl {
            slot::Control::Eof => event::ControlRecv::Eof,
            slot::Control::Cancelled => event::ControlRecv::Cancelled,
            slot::Control::Failed(error) => event::ControlRecv::Failed(error),
            slot::Control::Credit {
                cause,
                needs_rearm: arm,
            } => {
                if arm {
                    rearm.queue();
                }
                event::ControlRecv::Credit(cause)
            }
            slot::Control::NoChunk { needs_rearm: arm } => {
                if arm {
                    rearm.queue();
                }
                event::ControlRecv::NoChunk
            }
        }
    }
}

impl<'a, 'w, 'd, ID: Identity + 'w, W, M, R> Data<'a, 'w, 'd, ID, W, M, R>
where
    'd: 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Kind<W> + BorrowedData,
{
    /// Borrows the batch from the original lease in caller-owned storage.
    pub fn dispatch<'bytes, 'id>(
        self,
        backing: &'bytes mut Option<Backing<'d, R>>,
        cap: Bound<'id, batch::Capacity<'d, W>>,
    ) -> (
        Result<batch::Items<'bytes, W>, event::ControlRecv>,
        mem::raw::Unused<'id>,
    )
    where
        'w: 'bytes,
    {
        let Self {
            mut prepared,
            mut rearm,
            bytes,
            receipt,
            input: marker::PhantomData,
        } = self;
        let (bytes, _) = &mut backing.insert(Backing((bytes, receipt))).0;
        let (remaining, finished) = prepared.discard(bytes);
        if remaining.is_zero() {
            let unused = cap.empty();
            let arm = prepared.needs_rearm;
            drop(prepared);
            return (
                Err(discarded(rearm, arm, finished)),
                unused,
            );
        }
        let read = <W::Receive as receive::Policy<W>>::process::<ID>(
            prepared.transaction,
            bytes.as_mut_slice(),
            batch::Grant::new(cap),
            prepared.end,
        );
        let (produced, captured) = read.into_parts();
        let (chunk, unused) = produced.into_parts();
        Prepared::<ID, W, M::Ingress>::capture(
            prepared.engine,
            &mut prepared.needs_rearm,
            captured,
        );
        let next = if receive::raw::Batch::is_empty(&chunk) {
            drop(chunk);
            Err(Self::control(
                rearm,
                slot::Control::NoChunk {
                    needs_rearm: prepared.needs_rearm,
                },
            ))
        } else {
            if prepared.needs_rearm {
                rearm.queue();
            }
            Ok(batch::Items::from_raw(chunk))
        };
        (next, unused)
    }
}

impl<'a, 'w, 'd, ID: Identity + 'w, W, M, R> Data<'a, 'w, 'd, ID, W, M, R>
where
    'd: 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Kind<W> + ScopedData,
{
    pub fn scoped(self) -> Result<Chunk<'w, 'd, W, Disabled>, event::ControlRecv> {
        drop(self.receipt);
        Self::scoped_with(self.prepared, self.rearm, self.bytes)
    }
}

impl<'a, 'w, 'd, ID: Identity + 'w, W, R> Data<'a, 'w, 'd, ID, W, input::Retained, R>
where
    'd: 'w,
    W: input::Execution + 'w + 'd,
    <W::Receive as receive::Policy<W>>::Credit: Ownership<W>,
{
    pub fn retained(self) -> Result<(Chunk<'w, 'd, W>, R), event::ControlRecv> {
        <<W::Receive as receive::Policy<W>>::Credit as Ownership<W>>::own(self)
    }
}
