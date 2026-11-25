use dope_manifold::network::wire::send;
use dope_manifold::network::wire::send::progress::Plan;
use dope_manifold::network::wire::send::reclaim;
use o3::buffer::write::Sink as _;

use crate::common;

pub(crate) fn prepare<'a, const CAP: usize, I: send::Source<'a>>(
    send: send::Storage<'a, common::Buffer<CAP>>,
    plain: I,
) -> send::Prepared<'a, reclaim::OnSubmit, send::Plain<'a>> {
    let mut plan = Plan::new(send, plain);
    let (store, mut input) = plan.parts();
    let mut parts = input.take(store.bytes.available());
    for part in parts.take() {
        store
            .bytes
            .write_slice(part.bytes())
            .expect("buffered input");
    }
    parts.commit();
    plan.finish()
}
