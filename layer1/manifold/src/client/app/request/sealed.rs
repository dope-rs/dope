use dope_core::driver::route::Identity;
use dope_net::link::egress::data;
use o3::depot::queue::pool::fair;

use crate::client::app::request::{Ready, Refusal, Requests};
use crate::network::conn::egress::{self, credit, reserve::exact};

pub(super) fn transfer<'d, B, ID, W>(
    drain: &mut Requests<'_, '_, 'd, B, ID>,
    source: fair::raw::Binding<'_, 'd, egress::NonEmpty<B>, W>,
) -> Option<Result<(), exact::Failure>>
where
    B: data::raw::Payload<'d> + Unpin,
    ID: Identity,
    W: egress::Weight,
{
    // SAFETY: admission touches only the independent native queue and cannot
    // reenter this source. The original binding retains the source allocation.
    let head = unsafe { source.front_mut(drain.region) }?;
    let (index, geometry) = match drain.claim(head.get()) {
        Ok(claim) => claim,
        Err(Refusal::Saturated | Refusal::Exhausted) => return None,
        Err(Refusal::Rejected(cause)) => return Some(Err(cause)),
    };
    let queue = drain.queue;
    let cell = drain.region.borrow_mut(&queue.pool.store.node(index).cell);
    let permit = head.take_into::<_, 0>(&mut cell.value);
    permit.state_mut(drain.region).refund(geometry.wire());
    drop(permit);
    let cell = drain.region.borrow_mut(&queue.pool.store.node(index).cell);
    cell.initialize(geometry);
    queue.append(drain.region, index);
    Some(Ok(()))
}

pub(super) fn discard<'d, B: data::raw::Payload<'d>>(
    ready: &mut Ready<'_, '_, 'd, B>,
    account: credit::Account<'_, 'd>,
) {
    let node = ready.queue.pool.store.node(ready.index);
    node.release(ready.queue, ready.index, account, ready.token);
    unsafe { ready.token.borrow_mut(&node.cell).value.assume_init_drop() };
}
