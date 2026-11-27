use dope_manifold::network::wire::send;
use o3::buffer::write::Sink as _;

use crate::common;

pub(crate) fn prepare<'a, const CAP: usize, I: send::Source<'a>>(
    store: &mut common::Buffer<CAP>,
    input: &mut send::progress::Input<'a, I>,
) {
    for part in input.take(store.bytes.available()) {
        store
            .bytes
            .write_slice(part.bytes())
            .expect("buffered input");
    }
}
