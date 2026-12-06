use crate::conn::wire::ingress::{
    bodies::{Cid, Packet},
    frames,
};
use crate::conn::wire::path::local;
use o3::buffer;

pub(in crate::conn::wire::ingress) fn project<P: buffer::raw::Source>(
    auth: &Packet<P>,
    route: Option<local::Key>,
) -> (Option<frames::PacketCid<'_>>, &[u8]) {
    let bytes = auth.packet.as_ref();
    let cid = match auth.cid {
        Cid::None => None,
        Cid::Short(width, pto) => Some(frames::PacketCid {
            routed: route,
            // SAFETY: one_rtt admitted the header width on this same backing.
            bytes: unsafe { bytes.get_unchecked(1..width.end()) },
            pto,
        }),
    };
    // SAFETY: long and one_rtt keep the authenticated range and storage together.
    // Freeze conserves the original extent and contents.
    (cid, unsafe { bytes.get_unchecked(auth.body.clone()) })
}
