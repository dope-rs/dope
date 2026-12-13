use crate::conn::stream::{
    event::queue::{Permit, Push},
    resident::slot,
    state::Peer,
};
use crate::{
    conn::stream::resident::slot::store::recv::{
        self,
        map::{self, Queue},
    },
    errors::detail,
    stream::{self, RecvBuffer},
    wire::{frame, ranges::plan, stream::Initiator},
};
use map::storage::{Bound, Pending};
use o3::depot::{capacity, map::Entry, queue::indexed::keyed};

pub(super) mod queue;

pub trait Assembly<B> {}

impl Assembly<Vec<u8>> for Vec<u8> {}
impl<const ADAPTIVE: bool> Assembly<RecvBuffer<'_, ADAPTIVE>> for () {}

type Edit<'a, 's, B> = keyed::Edit<'a, 's, map::Node<B>, map::Lane<B>>;

const _: () = assert!(usize::BITS == u64::BITS);

fn apply<B: stream::Recv>(
    entry: &mut recv::Entry<B>,
    prepared: recv::Prepared<'_, B>,
    edit: &mut Edit<'_, '_, B>,
) {
    match prepared.ranges {
        plan::Prepared::Empty => {}
        plan::Prepared::One(value) => piece(&mut entry.buffer, value, edit),
        plan::Prepared::Many(pieces) => {
            for value in pieces {
                piece(&mut entry.buffer, value, edit);
            }
        }
    }
    entry.state.record(
        prepared.end,
        prepared.notice.unwrap_or(frame::Boundary::More),
    );
}

fn piece<B: stream::Recv>(
    buffer: &mut recv::Buffer<B>,
    piece: plan::Piece<'_, B>,
    edit: &mut Edit<'_, '_, B>,
) {
    match piece {
        plan::Piece::Ready { end, bytes } => {
            Queue::append(&mut buffer.assembled, bytes, edit);
            buffer.next = end;
            while let Some((node, slot)) = edit.take_through(&buffer.next) {
                let end = node.end();
                if end > buffer.next {
                    let skip = (buffer.next - node.start) as usize;
                    let bytes = node.bytes.into_suffix(skip);
                    buffer.assembled.push_back(bytes, slot);
                    buffer.next = end;
                } else {
                    slot.recycle();
                }
            }
        }
        plan::Piece::Gap { part, bytes } => {
            if edit
                .try_insert::<u64>(map::Node::piece(part, bytes))
                .is_err()
            {
                unreachable!("parts")
            }
        }
    }
}

pub(super) fn publish<B: stream::Recv, V>(
    pending: Pending<'_, '_, '_, B, V>,
    slots: capacity::Count,
    peer: &mut Peer,
    local: Initiator,
    events: &mut Permit<'_>,
) -> Result<(), detail::Streams> {
    let batch = pending.storage.nodes.try_batch(slots);
    let mut batch = match batch {
        Ok(batch) => batch,
        Err(error) => {
            drop(batch);
            pending.cancel(None);
            return Err(detail::Streams::Slots(error));
        }
    };
    let mut table = pending.table.commit();
    for Bound {
        index,
        resident,
        data,
    } in pending.values
    {
        let Some((node, mut edit)) = batch.edit(index) else {
            unreachable!("row")
        };
        let resident = match resident {
            Entry::Occupied(lease) => lease,
            Entry::Vacant(fresh) => table.bind(fresh, slot::Handle::new(index, node.generation)),
        };
        let readable = data.notice.is_some();
        apply(&mut node.value, data, &mut edit);
        let id = node.id;
        if readable {
            let (hold, key) = table.hold(&resident);
            if matches!(
                events.push_read(hold, key, &mut node.auxiliary, id),
                Push::Rollback
            ) {
                table.refund(&resident);
            }
        }
        peer.open(id, local);
    }
    Ok(())
}
