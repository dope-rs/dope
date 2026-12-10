use crate::network::conn::setup::Native;
use crate::network::{
    conn::{
        Receive, event,
        pool::{
            self,
            recv::{self, input, storage},
        },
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

pub(crate) fn read_native<'out, 'bytes, 'storage, 'w, 'd, ID, W, M, C, R>(
    control: &mut types::Control<'w, 'd, ID, W, impl Native<'d>>,
    recv: &mut pool::Receive<'storage, 'd, ID, W, M, R>,
    mut bytes: slot::Occupied<'bytes, crate::Received<'d>>,
    receipt: R,
    mut arm: bool,
    runtime: &mut W::Runtime<'w, 'd, ID>,
    output: slot::raw::Vacant<'out, Chunk<'w, 'd, W, C>>,
) -> Result<(slot::Occupied<'out, Chunk<'w, 'd, W, C>>, R), event::Disposition>
where
    'd: 'w + 'bytes + 'storage,
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
    R: 'storage,
    C: Ownership<W, pool::Store<W, M>>,
{
    let types::Control {
        engine,
        terminal,
        wire,
        send,
        ..
    } = control;
    let (ready, wake) = engine.establish.ready();
    let result = 'convert: {
        let terminal::Admission::Open(end) =
            terminal.both(engine.is_discarded(), &mut engine.recv, ready, &mut arm)
        else {
            let cause = event::ControlRecv::Discarded { finished: false };
            return Err(recv.reject(bytes, receipt, arm, cause));
        };
        let send = engine.active.get().is_none().then_some(send);
        let txn = match <<W as wire::Spec>::Receive as Policy<W>>::Reserve::reserve::<ID, M::Storage>(
            wire, send, runtime,
        ) {
            reserve::Outcome::Ready(txn) => txn,
            reserve::Outcome::Blocked(block) => {
                let parked = block.park(
                    &mut recv.storage,
                    &mut recv.rearm,
                    end,
                    wake,
                    (bytes, receipt),
                );
                return Err(event::Disposition::Parked(parked));
            }
            reserve::Outcome::Failed(cause) => {
                end.terminal(terminal::Terminal::Failed(cause.into()));
                return Err(recv.reject(bytes, receipt, arm, event::ControlRecv::NoChunk));
            }
        };
        if let Some(finished) =
            <W::Receive as Policy<W>>::Discard::consume(&mut engine.discard, bytes.get_mut())
        {
            drop(bytes);
            drop(txn);
            break 'convert Err(event::ControlRecv::Discarded { finished });
        }
        let credit = match C::arm::<ID, R>(&recv.storage, &recv.rearm, wake) {
            Ok(credit) => credit,
            Err(cause) => {
                drop(bytes);
                drop(txn);
                break 'convert Err(event::ControlRecv::Credit(cause));
            }
        };
        let item = W::Receive::read_lease::<ID>(txn, bytes.into_inner(), end);
        C::finish::<ID>(credit, item, &mut engine.recv, &mut arm, output)
    };
    recv.rearm.queue_if(arm);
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
        ready: ready::Target<'d>,
    ) -> Result<Self::Pending<'d, ID>, Arm>;

    fn finish<'out, 'w, 'd: 'w, ID: Identity>(
        credit: Self::Pending<'d, ID>,
        item: Option<<W::Receive as Policy<W>>::Native<'w, 'd>>,
        recv: &mut Receive<'d>,
        arm: &mut bool,
        output: slot::raw::Vacant<'out, Chunk<'w, 'd, W, Self>>,
    ) -> Result<slot::Occupied<'out, Chunk<'w, 'd, W, Self>>, event::ControlRecv>
    where
        W: 'w + 'd;
}

impl<W: wire::Spec, M: storage::raw::Mode> Ownership<W, M> for mode::Disabled {
    type Pending<'d, ID: Identity> = ();

    fn arm<'s, 'd: 's, ID: Identity, R: 's>(
        _: &M::Bound<'s, 'd, R>,
        _: &recv::Rearm<'_, 'd, ID>,
        _: ready::Target<'d>,
    ) -> Result<(), Arm> {
        Ok(())
    }

    fn finish<'out, 'w, 'd: 'w, ID: Identity>(
        _: (),
        item: Option<<W::Receive as Policy<W>>::Native<'w, 'd>>,
        _: &mut Receive<'d>,
        _: &mut bool,
        output: slot::raw::Vacant<'out, Chunk<'w, 'd, W, Self>>,
    ) -> Result<slot::Occupied<'out, Chunk<'w, 'd, W, Self>>, event::ControlRecv>
    where
        W: 'w + 'd,
    {
        Ok(output.insert(item.ok_or(event::ControlRecv::NoChunk)?.into()))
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
        ready: ready::Target<'d>,
    ) -> Result<credit::Pending<'d, ID>, Arm> {
        storage.get().arm(rearm.key().target().dispatch(), ready)
    }

    fn finish<'out, 'w, 'd: 'w, ID: Identity>(
        credit: credit::Pending<'d, ID>,
        item: Option<<W::Receive as Policy<W>>::Native<'w, 'd>>,
        recv: &mut Receive<'d>,
        arm: &mut bool,
        output: slot::raw::Vacant<'out, Chunk<'w, 'd, W, Self>>,
    ) -> Result<slot::Occupied<'out, Chunk<'w, 'd, W, Self>>, event::ControlRecv>
    where
        W: 'w + 'd,
    {
        match item {
            Some(cursor) => {
                recv.pause();
                *arm |= recv.has_cancel();
                Ok(output.insert(Chunk::retain(cursor.into(), credit.claim().into_return())))
            }
            None => {
                credit.cancel();
                Err(event::ControlRecv::NoChunk)
            }
        }
    }
}
