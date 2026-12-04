use crate::network::{
    conn::{
        Receive, event,
        pool::recv::{self, input, storage},
        slot::types,
    },
    wire::{
        self,
        receive::{Chunk, discard, mode, reserve},
        terminal,
    },
};
use dope_core::driver::receive::credit::error::Arm;
use dope_core::driver::{receive::credit, route::Identity, schedule::ready};

use crate::network::wire::receive::Policy;
use discard::Policy as _;
use o3::mem::slot;

use reserve::{Kind as _, Park as _};

pub(crate) fn read_native<'bytes, 'storage, 'w, 'd, ID, W, M, C, R>(
    control: &mut types::Control<'w, 'd, ID, W>,
    recv: &mut recv::Borrow<
        'storage,
        'd,
        ID,
        <<<W as wire::Spec>::Receive as Policy<W>>::Reserve as reserve::Kind<W>>::Store<
            <M as input::Mode<W>>::Storage,
        >,
        R,
    >,
    mut bytes: slot::Occupied<'bytes, crate::Received<'d>>,
    receipt: R,
    mut arm: bool,
    runtime: &mut W::Runtime<'w, 'd, ID>,
) -> Result<(Chunk<'w, 'd, W, C>, R), event::Disposition>
where
    'd: 'w + 'bytes + 'storage,
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
    R: 'storage,
    C: Ownership<
            W,
            <<<W as wire::Spec>::Receive as Policy<W>>::Reserve as reserve::Kind<W>>::Store<
                <M as input::Mode<W>>::Storage,
            >,
        >,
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
        let admit = if engine.lifecycle.close.is_discarded() {
            terminal::Admission::Closed
        } else {
            terminal.both(&mut engine.recv, ready, &mut arm)
        };
        let end = match admit {
            terminal::Admission::Open(end) => end,
            terminal::Admission::Closed => {
                drop(bytes);
                drop(receipt);
                if arm {
                    recv.rearm.queue();
                }
                return Err(event::Disposition::Control(event::ControlRecv::Discarded {
                    finished: false,
                }));
            }
        };
        let send = if engine.active.get().is_some() {
            None
        } else {
            Some(send)
        };
        let txn = match <<W as wire::Spec>::Receive as Policy<W>>::Reserve::reserve::<ID, M::Storage>(
            wire, send, runtime,
        ) {
            reserve::Outcome::Ready(txn) => txn,
            reserve::Outcome::Blocked(block) => {
                drop(end);
                let parked = block.park(
                    &mut recv.storage,
                    &mut recv.rearm,
                    engine,
                    event::Data::new(bytes.into_inner(), receipt),
                );
                return Err(event::Disposition::Parked(parked));
            }
            reserve::Outcome::Failed(cause) => {
                end.terminal(terminal::Terminal::Failed(cause.into()));
                drop(bytes);
                drop(receipt);
                if arm {
                    recv.rearm.queue();
                }
                return Err(event::Disposition::Control(event::ControlRecv::NoChunk));
            }
        };
        let (rest, finished) =
            <W::Receive as Policy<W>>::Discard::consume(&mut engine.discard, bytes.get_mut());
        if rest.is_zero() {
            drop(bytes);
            drop(txn);
            drop(end);
            break 'convert Err(event::ControlRecv::Discarded { finished });
        }
        let credit = match C::arm::<ID, R>(&recv.storage, &recv.rearm, ready) {
            Ok(credit) => credit,
            Err(cause) => {
                drop(bytes);
                drop(txn);
                drop(end);
                break 'convert Err(event::ControlRecv::Credit(cause));
            }
        };
        let item = W::Receive::read_lease::<ID>(txn, bytes.into_inner(), end);
        C::finish::<ID>(credit, item, &mut engine.recv, &mut arm)
    };
    if arm {
        recv.rearm.queue();
    }
    match result {
        Ok(chunk) => Ok((chunk, receipt)),
        Err(error) => Err(event::Disposition::Control(error)),
    }
}

pub(crate) trait Ownership<W: wire::Spec, M: storage::raw::Mode>:
    mode::Credit + Sized
{
    type Pending<'d, ID: Identity>;

    fn arm<'s, 'd: 's, ID: Identity, R: 's>(
        storage: &M::Bound<'s, 'd, R>,
        rearm: &recv::Rearm<'_, 'd, ID>,
        ready: ready::Handle<'d>,
    ) -> Result<Self::Pending<'d, ID>, Arm>;

    fn finish<'w, 'd: 'w, ID: Identity>(
        credit: Self::Pending<'d, ID>,
        item: Option<<W::Receive as Policy<W>>::Native<'w, 'd>>,
        recv: &mut Receive<'d>,
        arm: &mut bool,
    ) -> Result<Chunk<'w, 'd, W, Self>, event::ControlRecv>
    where
        W: 'w + 'd;
}

impl<W: wire::Spec, M: storage::raw::Mode> Ownership<W, M> for mode::Disabled {
    type Pending<'d, ID: Identity> = ();

    fn arm<'s, 'd: 's, ID: Identity, R: 's>(
        _: &M::Bound<'s, 'd, R>,
        _: &recv::Rearm<'_, 'd, ID>,
        _: ready::Handle<'d>,
    ) -> Result<(), Arm> {
        Ok(())
    }

    fn finish<'w, 'd: 'w, ID: Identity>(
        _: (),
        item: Option<<W::Receive as Policy<W>>::Native<'w, 'd>>,
        _: &mut Receive<'d>,
        _: &mut bool,
    ) -> Result<Chunk<'w, 'd, W, Self>, event::ControlRecv>
    where
        W: 'w + 'd,
    {
        item.map(Into::into).ok_or(event::ControlRecv::NoChunk)
    }
}

impl<W> Ownership<W, mode::Enabled> for mode::Enabled
where
    W: wire::Spec,
    W::Receive: Policy<W, Credit = Self>,
{
    type Pending<'d, ID: Identity> = credit::Pending<'d, ID>;

    fn arm<'s, 'd: 's, ID: Identity, R: 's>(
        storage: &storage::Loan<'s, 'd, R>,
        rearm: &recv::Rearm<'_, 'd, ID>,
        ready: ready::Handle<'d>,
    ) -> Result<credit::Pending<'d, ID>, Arm> {
        storage
            .get()
            .arm(rearm.key().target().dispatch(), ready.target())
    }

    fn finish<'w, 'd: 'w, ID: Identity>(
        credit: credit::Pending<'d, ID>,
        item: Option<<W::Receive as Policy<W>>::Native<'w, 'd>>,
        recv: &mut Receive<'d>,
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
