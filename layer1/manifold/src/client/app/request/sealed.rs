use crate::client::app::request::{Ready, Refusal, Requests};
use crate::network::conn::egress::{self, credit};
use dope_core::driver::route::Identity;
use dope_net::link::egress::data;
use o3::depot::queue::pool::fair;

pub(super) fn drain<'d, B: data::raw::Payload<'d> + Unpin, ID: Identity, W: egress::Weight>(
    requests: &mut Requests<'_, '_, 'd, B, ID>,
    source: fair::raw::Binding<'_, 'd, egress::NonEmpty<B>, W>,
) -> (bool, Result<(), Refusal>) {
    let mut released = false;
    // SAFETY: admission only touches the independent native queue. The
    // original binding retains the source and no caller can reenter it.
    while let Some(head) = unsafe { source.front_mut(requests.region) } {
        let (slot, geometry) = match requests.claim(head.get()) {
            Ok(claim) => claim,
            Err(cause) => return (released, Err(cause)),
        };
        let queue = requests.queue;
        let (index, node) = slot.into_parts();
        let cell = requests.region.borrow_mut(&node.cell);
        let permit = head.take_into::<_, 0>(&mut cell.value);
        permit.state_mut(requests.region).refund(geometry.wire());
        drop(permit);
        // SAFETY: the detached destination owns the payload with its admitted geometry.
        unsafe { queue.publish(requests.region, index, node, geometry) };
        released = true;
    }
    (released, Ok(()))
}

pub(super) fn discard<'d, B: data::raw::Payload<'d>>(
    ready: &mut Ready<'_, '_, 'd, B>,
    account: credit::Account<'_, 'd>,
) {
    let node = ready.queue.pool.store.node(ready.index);
    node.release(ready.queue, ready.index, account, ready.token);
    unsafe { ready.token.borrow_mut(&node.cell).value.assume_init_drop() };
}
