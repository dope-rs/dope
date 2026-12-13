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
use dope_core::io::socket;
use o3::buffer::storage::provided;
use o3::mem::slot;

use reserve::{Kind as _, Park as _};

type Txn<'a, 'w, 'd, ID, W> =
    <<<W as wire::Spec>::Receive as Policy<W>>::Reserve as reserve::Kind<W>>::Transaction<
        'a,
        'w,
        'd,
        ID,
    >;
type Receiver<'d, N> = <<N as Native<'d>>::Fd as socket::raw::Endpoint<'d>>::Receiver;
type Admitted<'a, 'b, 'w, 'd, ID, W, N, R> = (
    Txn<'a, 'w, 'd, ID, W>,
    terminal::Both<'a, 'd, terminal::Error<'w, W>, Receiver<'d, N>>,
    ready::Target<'d>,
    slot::Occupied<'b, crate::Received<'d>>,
    R,
);

pub(crate) fn admit<'a, 'b, 's, 'w: 'a, 'd: 'w + 'b + 's, ID, W, M, N, R>(
    (native, (send, fields)): &'a mut crate::Control<'w, 'd, ID, W, N>,
    recv: &mut pool::Receive<'s, 'd, ID, W, M, R>,
    mut bytes: slot::Occupied<'b, crate::Received<'d>>,
    receipt: R,
    arm: &'a mut bool,
    runtime: &'a mut W::Runtime<'w, 'd, ID>,
) -> Result<Admitted<'a, 'b, 'w, 'd, ID, W, N, R>, event::Disposition>
where
    ID: Identity + 'w,
    W: wire::Spec + 'd,
    M: input::Mode<W>,
    N: Native<'d>,
    R: 's,
{
    let types::Fields {
        engine,
        terminal,
        wire,
        ..
    } = fields;
    let initial = *arm;
    let (ready, wake) = native.ready();
    let terminal::Admission::Open(end) =
        terminal.both(engine.is_discarded(), &mut engine.recv, ready, arm)
    else {
        let cause = event::ControlRecv::Discarded { finished: false };
        return Err(recv.reject(bytes, receipt, initial, cause));
    };
    let send = engine.active.get().is_none().then_some(send);
    let txn =
        match <W::Receive as Policy<W>>::Reserve::reserve::<ID, M::Storage>(wire, send, runtime) {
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
                let arm = end.terminal(terminal::Terminal::Failed(cause.into()));
                return Err(recv.reject(
                    bytes,
                    receipt,
                    arm.is_needed(),
                    event::ControlRecv::NoChunk,
                ));
            }
        };
    if let Some(finished) =
        <W::Receive as Policy<W>>::Discard::consume(&mut engine.discard, bytes.get_mut())
    {
        drop(txn);
        return Err(recv.reject(
            bytes,
            receipt,
            initial,
            event::ControlRecv::Discarded { finished },
        ));
    }
    Ok((txn, end, wake, bytes, receipt))
}

type Delivered<'out, 'w, 'd, W, A, C, R> = (slot::Occupied<'out, Chunk<'w, 'd, W, A, C>>, R);

pub(crate) fn read_native<'out, 'b, 's, 'w, 'd: 'w + 'b + 's, ID, W, M, A, C, R>(
    control: &mut crate::Control<'w, 'd, ID, W, impl Native<'d>>,
    recv: &mut pool::Receive<'s, 'd, ID, W, M, R>,
    bytes: slot::Occupied<'b, crate::Received<'d>>,
    receipt: R,
    mut arm: bool,
    runtime: &mut W::Runtime<'w, 'd, ID>,
    output: slot::Vacant<'out, Chunk<'w, 'd, W, A, C>>,
) -> Result<Delivered<'out, 'w, 'd, W, A, C, R>, event::Disposition>
where
    ID: Identity + 'w,
    W: wire::Spec + 'd,
    M: input::Mode<W>,
    A: provided::raw::Bill + 'w,
    C: Ownership<W, pool::Store<W, M>>,
    R: 's,
{
    let (txn, end, wake, bytes, receipt) =
        admit::<ID, W, M, _, R>(control, recv, bytes, receipt, &mut arm, runtime)?;
    let credit = match C::arm::<ID, R>(&recv.storage, &recv.rearm, wake) {
        Ok(credit) => credit,
        Err(cause) => {
            drop(txn);
            return Err(recv.reject(bytes, receipt, arm, event::ControlRecv::Credit(cause)));
        }
    };
    let item = W::Receive::read_lease::<ID>(txn, bytes.into_inner(), end);
    let (_, (_, fields)) = control;
    let result = C::finish::<ID, A>(credit, item, &mut fields.engine.recv, &mut arm, output);
    recv.rearm.queue_if(arm);
    match result {
        Ok(chunk) => Ok((chunk, receipt)),
        Err(error) => Err(event::Disposition::Control(error)),
    }
}

pub(crate) trait Ownership<W: wire::Spec, M: storage::Mode>: mode::Credit + Sized {
    type Pending<'d, ID: Identity>;

    fn arm<'s, 'd: 's, ID: Identity, R: 's>(
        storage: &M::Bound<'s, 'd, R>,
        rearm: &recv::Rearm<'_, 'd, ID>,
        ready: ready::Target<'d>,
    ) -> Result<Self::Pending<'d, ID>, Arm>;

    fn finish<'out, 'w, 'd: 'w, ID: Identity, A: provided::raw::Bill + 'w>(
        credit: Self::Pending<'d, ID>,
        item: Option<<W::Receive as Policy<W>>::Native<'w, 'd>>,
        recv: &mut Receive<'d>,
        arm: &mut bool,
        output: slot::Vacant<'out, Chunk<'w, 'd, W, A, Self>>,
    ) -> Result<slot::Occupied<'out, Chunk<'w, 'd, W, A, Self>>, event::ControlRecv>
    where
        W: 'w + 'd;
}

impl<W: wire::Spec, M: storage::Mode> Ownership<W, M> for mode::Disabled {
    type Pending<'d, ID: Identity> = ();

    fn arm<'s, 'd: 's, ID: Identity, R: 's>(
        _: &M::Bound<'s, 'd, R>,
        _: &recv::Rearm<'_, 'd, ID>,
        _: ready::Target<'d>,
    ) -> Result<(), Arm> {
        Ok(())
    }

    fn finish<'out, 'w, 'd: 'w, ID: Identity, A: provided::raw::Bill + 'w>(
        _: (),
        item: Option<<W::Receive as Policy<W>>::Native<'w, 'd>>,
        _: &mut Receive<'d>,
        _: &mut bool,
        output: slot::Vacant<'out, Chunk<'w, 'd, W, A, Self>>,
    ) -> Result<slot::Occupied<'out, Chunk<'w, 'd, W, A, Self>>, event::ControlRecv>
    where
        W: 'w + 'd,
    {
        let chunk = item.ok_or(event::ControlRecv::NoChunk)?.into();
        Ok(output.insert(chunk.bill()))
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
        storage.credit.arm(rearm.key().target().dispatch(), ready)
    }

    fn finish<'out, 'w, 'd: 'w, ID: Identity, A: provided::raw::Bill + 'w>(
        credit: credit::Pending<'d, ID>,
        item: Option<<W::Receive as Policy<W>>::Native<'w, 'd>>,
        recv: &mut Receive<'d>,
        arm: &mut bool,
        output: slot::Vacant<'out, Chunk<'w, 'd, W, A, Self>>,
    ) -> Result<slot::Occupied<'out, Chunk<'w, 'd, W, A, Self>>, event::ControlRecv>
    where
        W: 'w + 'd,
    {
        match item {
            Some(cursor) => {
                recv.pause();
                *arm |= recv.has_cancel();
                let chunk = Chunk::retain(cursor.into(), credit.claim().into_return());
                Ok(output.insert(chunk.bill()))
            }
            None => {
                credit.cancel();
                Err(event::ControlRecv::NoChunk)
            }
        }
    }
}
