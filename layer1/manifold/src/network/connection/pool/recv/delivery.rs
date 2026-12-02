use crate::network::{
    connection::{
        duplex, event,
        pool::recv::{self, input, storage},
        slot::types,
    },
    wire::{
        self,
        receive::{self, Chunk, discard, mode, reserve},
        terminal,
    },
};
use dope_core::{
    driver::{
        receive::credit,
        route::{self, Identity},
        schedule::ready,
    },
    io::recv::Lease,
};

use discard::Policy as _;
use receive::Policy as _;
use reserve::Kind as _;
use storage::raw::Mode as _;

pub(crate) fn read_native<'bytes, 'storage, 'w, 'd, ID, W, M, C>(
    control: &mut types::Control<'w, 'd, ID, W>,
    recv: &mut recv::Borrow<'storage, 'd, ID, input::Ingress<W, M>>,
    mut bytes: o3::mem::slot::Occupied<'bytes, Lease<'d>>,
    mut arm: bool,
    runtime: &mut W::Runtime<'w, 'd, ID>,
) -> Result<Chunk<'w, 'd, W, C>, event::Disposition>
where
    'd: 'w + 'bytes + 'storage,
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
    C: Ownership<W, input::Ingress<W, M>>,
{
    let types::Control {
        engine,
        terminal,
        wire,
        send,
        ..
    } = control;
    let ready = engine.establish.ready_handle();
    let result = 'convert: {
        let admission = if engine.operations.lifecycle.close.is_discarded() {
            terminal::Admission::Closed
        } else {
            terminal.both(&mut engine.operations.recv, ready, &mut arm)
        };
        let end = match admission {
            terminal::Admission::Open(end) => end,
            terminal::Admission::Closed => {
                drop(bytes);
                if arm {
                    recv.rearm.queue();
                }
                return Err(event::Disposition::Control(event::ControlRecv::Discarded {
                    finished: false,
                }));
            }
        };
        let send = if engine.operations.sending.is_inflight() {
            None
        } else {
            Some(send)
        };
        let transaction = match receive::Reserve::<W>::reserve::<ID>(wire, send, runtime) {
            reserve::Outcome::Ready(transaction) => transaction,
            reserve::Outcome::Blocked(block) => {
                drop(end);
                let parked = receive::Reserve::<W>::wait::<ID, (), M::Storage>(
                    block,
                    &mut recv.storage,
                    &mut recv.rearm,
                    engine,
                    event::Data::new(bytes.into_inner(), ()),
                );
                return Err(event::Disposition::Parked(parked));
            }
            reserve::Outcome::Failed(cause) => {
                end.terminal(terminal::Terminal::Failed(cause.into()));
                drop(bytes);
                if arm {
                    recv.rearm.queue();
                }
                return Err(event::Disposition::Control(event::ControlRecv::NoChunk));
            }
        };
        let (remaining, finished) = <W::Receive as receive::Policy<W>>::Discard::consume(
            &mut engine.discard,
            bytes.get_mut(),
        );
        if remaining.is_zero() {
            drop(bytes);
            drop(transaction);
            drop(end);
            break 'convert Err(event::ControlRecv::Discarded { finished });
        }
        let credit = match C::arm::<ID>(
            input::Ingress::<W, M>::binding::<ID, ()>(&recv.storage),
            recv.rearm.key().target().dispatch(),
            ready.target(),
        ) {
            Ok(credit) => credit,
            Err(cause) => {
                drop(bytes);
                drop(transaction);
                drop(end);
                break 'convert Err(event::ControlRecv::Credit(cause));
            }
        };
        let item = W::Receive::read_lease::<ID>(transaction, bytes.into_inner(), end);
        C::finish::<ID>(credit, item, &mut engine.operations.recv, &mut arm)
    };
    if arm {
        recv.rearm.queue();
    }
    result.map_err(event::Disposition::Control)
}

pub(crate) trait Ownership<W: wire::Spec, M: storage::raw::Mode>:
    mode::Credit + Sized
{
    type Pending<'d, ID: Identity>;

    fn arm<'d, ID: Identity>(
        binding: <M as mode::Flag>::Binding<'_, 'd, ID>,
        target: route::Operation<'d, ID>,
        ready: ready::Target<'d>,
    ) -> Result<Self::Pending<'d, ID>, credit::error::Arm>;

    fn finish<'w, 'd: 'w, ID: Identity>(
        credit: Self::Pending<'d, ID>,
        item: Option<<W::Receive as receive::Policy<W>>::Native<'w, 'd>>,
        recv: &mut duplex::receive::Receive<'d>,
        arm: &mut bool,
    ) -> Result<Chunk<'w, 'd, W, Self>, event::ControlRecv>
    where
        W: 'w + 'd;
}

impl<W: wire::Spec, M: storage::raw::Mode> Ownership<W, M> for mode::Disabled {
    type Pending<'d, ID: Identity> = ();

    fn arm<'d, ID: Identity>(
        _: <M as mode::Flag>::Binding<'_, 'd, ID>,
        _: route::Operation<'d, ID>,
        _: ready::Target<'d>,
    ) -> Result<(), credit::error::Arm> {
        Ok(())
    }

    fn finish<'w, 'd: 'w, ID: Identity>(
        _: (),
        item: Option<<W::Receive as receive::Policy<W>>::Native<'w, 'd>>,
        _: &mut duplex::receive::Receive<'d>,
        _: &mut bool,
    ) -> Result<Chunk<'w, 'd, W, Self>, event::ControlRecv>
    where
        W: 'w + 'd,
    {
        item.map(Into::into).ok_or(event::ControlRecv::NoChunk)
    }
}

impl<W, M> Ownership<W, M> for mode::Enabled
where
    W: wire::Spec,
    W::Receive: receive::Policy<W, Credit = Self>,
    M: storage::raw::Mode + mode::Stored,
{
    type Pending<'d, ID: Identity> = credit::Pending<'d, ID>;

    fn arm<'d, ID: Identity>(
        binding: <M as mode::Flag>::Binding<'_, 'd, ID>,
        target: route::Operation<'d, ID>,
        ready: ready::Target<'d>,
    ) -> Result<credit::Pending<'d, ID>, credit::error::Arm> {
        <M as mode::Stored>::arm(binding, target, ready)
    }

    fn finish<'w, 'd: 'w, ID: Identity>(
        credit: credit::Pending<'d, ID>,
        item: Option<<W::Receive as receive::Policy<W>>::Native<'w, 'd>>,
        recv: &mut duplex::receive::Receive<'d>,
        arm: &mut bool,
    ) -> Result<Chunk<'w, 'd, W, Self>, event::ControlRecv>
    where
        W: 'w + 'd,
    {
        match item {
            Some(cursor) => {
                recv.pause();
                *arm |= recv.has_cancel();
                let chunk = Chunk::retain(cursor.into(), credit.claim().into_return());
                Ok(chunk)
            }
            None => {
                credit.cancel();
                Err(event::ControlRecv::NoChunk)
            }
        }
    }
}
