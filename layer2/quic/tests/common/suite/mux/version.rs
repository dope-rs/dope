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

pub(crate) fn try_wire(
    odcid: &[u8],
    echo: &[u8],
    new_scid: &[u8],
    token: &[u8],
) -> Result<Vec<u8>, Wire> {
    let dcid = cid::Ref::new(echo).map_err(Wire::Destination)?;
    let scid = cid::Ref::new(new_scid).map_err(Wire::Source)?;
    let mut wire = retry::Suffix::encode_into(Vec::new(), QUIC_V1, dcid, scid, token)
        .map_err(|rejected| Wire::Allocation(rejected.into_parts().1))?;
    let tag = {
        let odcid = cid::Ref::new(odcid).map_err(Wire::Original)?;
        let mut aad = Vec::new();
        aad.write_slices([&[odcid.length().get()], odcid.into_slice(), wire.as_ref()])
            .map_err(Wire::Allocation)?;
        retry::Key::try_new()
            .map_err(Wire::Crypto)?
            .tag_from_aad(&aad)
            .map_err(Wire::Crypto)?
    };
    wire.append().write_slice(&tag).map_err(Wire::Allocation)?;
    Ok(wire.into_storage())
}

pub(crate) fn unsupported(dcid: &[u8], scid: &[u8], len: usize) -> Vec<u8> {
    let mut wire = vec![0xc0];
    wire.extend_from_slice(&0xface_b00c_u32.to_be_bytes());
    wire.push(dcid.len() as u8);
    wire.extend_from_slice(dcid);
    wire.push(scid.len() as u8);
    wire.extend_from_slice(scid);
    wire.resize(len, 0);
    wire
}

pub(crate) fn negotiation(dcid: &[u8], scid: &[u8], versions: &[u32]) -> Vec<u8> {
    let mut wire = vec![0x80];
    wire.extend_from_slice(&0_u32.to_be_bytes());
    wire.push(dcid.len() as u8);
    wire.extend_from_slice(dcid);
    wire.push(scid.len() as u8);
    wire.extend_from_slice(scid);
    for version in versions {
        wire.extend_from_slice(&version.to_be_bytes());
    }
    wire
}
