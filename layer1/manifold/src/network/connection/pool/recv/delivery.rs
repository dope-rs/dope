use crate::network::{
    connection::{duplex, event, pool::recv::input},
    wire::{
        self,
        receive::{self, Chunk, batch, discard, mode, reserve},
        terminal,
    },
};
use dope_core::{
    driver::{
        receive::credit,
        route::{self, Identity},
        schedule::{app::batch::Reserved, ready},
    },
    io::recv::Lease,
};

use discard::Policy as _;
use receive::Policy as _;

pub(crate) fn borrowed<'turn, 'input, 'a, 'w: 'input + 'a, 'd: 'w, ID, W>(
    discard: &mut <<W::Receive as receive::Policy<W>>::Discard as discard::Policy>::State,
    end: terminal::Both<'_, 'd, terminal::Error<'w, W>>,
    transaction: <<W::Receive as receive::Policy<W>>::Reserve as reserve::Kind<W>>::Transaction<
        'a,
        'w,
        'd,
        ID,
    >,
    bytes: &'input mut Lease<'d>,
    capacity: Reserved<'turn, 'd, batch::Capacity<'d, W>>,
) -> (
    Result<batch::Items<'input, W>, event::ControlRecv>,
    Reserved<'turn, 'd, ()>,
)
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
{
    let (remaining, finished) =
        <W::Receive as receive::Policy<W>>::Discard::consume(discard, bytes);
    if remaining.is_zero() {
        drop(transaction);
        drop(end);
        return (
            Err(event::ControlRecv::Discarded { finished }),
            capacity.empty(),
        );
    }
    let produced = W::Receive::process::<ID>(
        transaction,
        bytes.as_mut_slice(),
        batch::Grant::new(capacity),
        end,
    );
    let (output, quota) = produced.into_parts();
    let input = if receive::raw::Batch::is_empty(&output) {
        drop(output);
        Err(event::ControlRecv::NoChunk)
    } else {
        Ok(batch::Items::from_raw(output))
    };
    (input, quota)
}

pub(crate) fn scoped<'a, 'w: 'a, 'd: 'w, ID, W>(
    discard: &mut <<W::Receive as receive::Policy<W>>::Discard as discard::Policy>::State,
    end: terminal::Both<'_, 'd, terminal::Error<'w, W>>,
    transaction: <<W::Receive as receive::Policy<W>>::Reserve as reserve::Kind<W>>::Transaction<
        'a,
        'w,
        'd,
        ID,
    >,
    mut bytes: Lease<'d>,
) -> Result<Chunk<'w, 'd, W, mode::Disabled>, event::ControlRecv>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
{
    let (remaining, finished) =
        <W::Receive as receive::Policy<W>>::Discard::consume(discard, &mut bytes);
    if remaining.is_zero() {
        drop(bytes);
        drop(transaction);
        drop(end);
        return Err(event::ControlRecv::Discarded { finished });
    }
    let item = W::Receive::read_lease::<ID>(transaction, bytes, end);
    item.map(Chunk::from_raw).ok_or(event::ControlRecv::NoChunk)
}

pub(crate) trait Ownership<W: input::Execution>: mode::Credit {
    type Pending<'d, ID: Identity>;

    fn arm<'d, ID: Identity>(
        binding: <W::Retained as mode::Flag>::Binding<'_, 'd, ID>,
        target: route::Operation<'d, ID>,
        ready: ready::Target<'d>,
    ) -> Result<Self::Pending<'d, ID>, credit::error::Arm>;

    fn finish<'w, 'd: 'w, ID: Identity>(
        credit: Self::Pending<'d, ID>,
        item: Option<<W::Receive as receive::Policy<W>>::Cursor<'w, 'd>>,
        recv: &mut duplex::receive::Receive<'d>,
        arm: &mut bool,
    ) -> Result<Chunk<'w, 'd, W>, event::ControlRecv>
    where
        W: 'w + 'd;
}

impl<W> Ownership<W> for mode::Disabled
where
    W: input::Execution,
    W::Receive: receive::Policy<W, Credit = Self>,
{
    type Pending<'d, ID: Identity> = ();

    fn arm<'d, ID: Identity>(
        _: <W::Retained as mode::Flag>::Binding<'_, 'd, ID>,
        _: route::Operation<'d, ID>,
        _: ready::Target<'d>,
    ) -> Result<(), credit::error::Arm> {
        Ok(())
    }

    fn finish<'w, 'd: 'w, ID: Identity>(
        _: (),
        item: Option<<W::Receive as receive::Policy<W>>::Cursor<'w, 'd>>,
        _: &mut duplex::receive::Receive<'d>,
        _: &mut bool,
    ) -> Result<Chunk<'w, 'd, W>, event::ControlRecv>
    where
        W: 'w + 'd,
    {
        item.map(Chunk::from_raw).ok_or(event::ControlRecv::NoChunk)
    }
}

impl<W> Ownership<W> for mode::Enabled
where
    W: input::Execution,
    W::Receive: receive::Policy<W, Credit = Self>,
    W::Retained: mode::Stored,
{
    type Pending<'d, ID: Identity> = credit::Pending<'d, ID>;

    fn arm<'d, ID: Identity>(
        binding: <W::Retained as mode::Flag>::Binding<'_, 'd, ID>,
        target: route::Operation<'d, ID>,
        ready: ready::Target<'d>,
    ) -> Result<credit::Pending<'d, ID>, credit::error::Arm> {
        <W::Retained as mode::Stored>::arm(binding, target, ready)
    }

    fn finish<'w, 'd: 'w, ID: Identity>(
        credit: credit::Pending<'d, ID>,
        item: Option<<W::Receive as receive::Policy<W>>::Cursor<'w, 'd>>,
        recv: &mut duplex::receive::Receive<'d>,
        arm: &mut bool,
    ) -> Result<Chunk<'w, 'd, W>, event::ControlRecv>
    where
        W: 'w + 'd,
    {
        match item {
            Some(cursor) => {
                recv.pause();
                *arm |= recv.has_cancel();
                let chunk = Chunk::from_raw(cursor).retain(credit.claim().into_return());
                Ok(chunk)
            }
            None => {
                credit.cancel();
                Err(event::ControlRecv::NoChunk)
            }
        }
    }
}
