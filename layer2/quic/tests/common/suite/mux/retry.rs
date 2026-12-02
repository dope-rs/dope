use dope_quic::wire::packet::{QUIC_V1, cid, long::retry};
use o3::alloc;
use o3::buffer::write::{Sink as _, consume};

#[derive(Debug)]
pub enum Wire {
    Destination(consume::Error),
    Source(consume::Error),
    Original(consume::Error),
    Allocation(alloc::Error),
    Crypto(retry::Crypto),
}

pub fn try_tag(odcid: &[u8], head: &[u8]) -> Result<[u8; retry::INTEGRITY_TAG_LEN], Wire> {
    let odcid = cid::Ref::new(odcid).map_err(Wire::Original)?;
    let mut aad = Vec::new();
    aad.write_slices([&[odcid.length().get()], odcid.into_slice(), head])
        .map_err(Wire::Allocation)?;
    retry::Key::try_new()
        .map_err(Wire::Crypto)?
        .tag_from_aad(&aad)
        .map_err(Wire::Crypto)
}

pub fn try_wire(odcid: &[u8], echo: &[u8], new_scid: &[u8], token: &[u8]) -> Result<Vec<u8>, Wire> {
    let dcid = cid::Ref::new(echo).map_err(Wire::Destination)?;
    let scid = cid::Ref::new(new_scid).map_err(Wire::Source)?;
    let mut wire = retry::Suffix::encode_into(Vec::new(), QUIC_V1, dcid, scid, token)
        .map_err(|rejected| Wire::Allocation(rejected.into_parts().1))?;
    let tag = try_tag(odcid, wire.as_ref())?;
    wire.append().write_slice(&tag).map_err(Wire::Allocation)?;
    Ok(wire.into_storage())
}
