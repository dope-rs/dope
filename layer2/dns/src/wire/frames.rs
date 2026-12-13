use std::mem;

use o3::buffer::{bytes::bounded::Value, pool, storage::inline};

use crate::{
    Datagram, QueryPacket,
    query::family,
    storage::queries::tx::Epoch,
    wire::{Id, cookies, records},
};

const LEGACY_DATAGRAM_BYTES: usize = 512;
const HEADER_BYTES: usize = 12;
const QUESTION_TRAILER_BYTES: usize = 4;
const OPT_RECORD_BYTES: usize = 11;
const OPTION_HEADER_BYTES: usize = 4;
const MAX_COOKIE_OPTION_BYTES: usize =
    OPTION_HEADER_BYTES + cookies::CLIENT_BYTES + cookies::MAX_SERVER_BYTES;
const QUERY_OVERHEAD_BYTES: usize =
    HEADER_BYTES + QUESTION_TRAILER_BYTES + OPT_RECORD_BYTES + MAX_COOKIE_OPTION_BYTES;
pub(crate) const MAX_QUERY_BYTES: usize = QUERY_OVERHEAD_BYTES + crate::host::Name::MAX_WIRE_LEN;
const STREAM_PREFIX_BYTES: usize = 2;
const NAME: usize = crate::host::Name::MAX_WIRE_LEN - 2;
const PREFIX: usize = HEADER_BYTES + 1;
pub(crate) const EDNS_PAYLOAD: u16 = 1232;
pub(crate) const MAX_STREAM_FRAME_BYTES: usize =
    STREAM_PREFIX_BYTES + MAX_QUERY_BYTES - MAX_COOKIE_OPTION_BYTES;

pub(crate) struct Builder<'a> {
    id: Id,
    name: &'a crate::host::Name,
    family: family::Version,
}

impl<'a> Builder<'a> {
    pub(crate) const fn new(id: Id, name: &'a crate::host::Name, family: family::Version) -> Self {
        Self { id, name, family }
    }

    pub(crate) fn udp(
        self,
        mut out: QueryPacket,
        epoch: Epoch,
        client: cookies::Client,
        server: Option<&cookies::Server>,
    ) -> Datagram {
        const TAIL: usize = MAX_QUERY_BYTES - PREFIX - NAME - cookies::MAX_SERVER_BYTES;

        let server = match server {
            Some(server) => Value::from(server),
            None => Value::prefix(&[]),
        };
        let len = cookies::CLIENT_BYTES as u16 + server.as_slice().len() as u16;
        let mut header = [0; PREFIX];
        let mut tail = [0; TAIL];
        self.question(&mut header, &mut tail);
        tail[14..16].copy_from_slice(&(OPTION_HEADER_BYTES as u16 + len).to_be_bytes());
        tail[16..18].copy_from_slice(&cookies::OPTION.to_be_bytes());
        tail[18..20].copy_from_slice(&len.to_be_bytes());
        tail[20..].copy_from_slice(&client.into_bytes());
        let fill = pool::Fill::new(&mut out);
        let (fill, header) = fill.write::<PREFIX, { MAX_QUERY_BYTES - PREFIX }>((&header).into());
        let (fill, name) =
            fill.write::<NAME, { TAIL + cookies::MAX_SERVER_BYTES }>(self.name.into());
        Self::name(&mut header[HEADER_BYTES], name);
        let (fill, _) = fill.write::<TAIL, { cookies::MAX_SERVER_BYTES }>((&tail).into());
        fill.finish(server);
        Datagram::new(out, (self.id, epoch))
    }

    pub(crate) fn tcp(self) -> inline::Bytes<MAX_STREAM_FRAME_BYTES, u16> {
        const START: usize = STREAM_PREFIX_BYTES + PREFIX;
        const TAIL: usize = MAX_STREAM_FRAME_BYTES - START - NAME;

        let len = (QUERY_OVERHEAD_BYTES - MAX_COOKIE_OPTION_BYTES + self.name.wire_len()) as u16;
        let mut header = [0; START];
        header[..2].copy_from_slice(&len.to_be_bytes());
        let mut tail = [0; TAIL];
        self.question(&mut header, &mut tail);
        let mut out = inline::Bytes::new();
        let fill = inline::Fill::new(&mut out);
        let (fill, header) = fill.write::<START, { NAME + TAIL }>((&header).into());
        let (fill, name) = fill.write::<NAME, TAIL>(self.name.into());
        Self::name(&mut header[STREAM_PREFIX_BYTES + HEADER_BYTES], name);
        fill.finish((&tail).into());
        out
    }

    fn question<const H: usize, const T: usize>(&self, header: &mut [u8; H], tail: &mut [u8; T]) {
        let header = &mut header[const { H - PREFIX }..];
        header[..2].copy_from_slice(&self.id.wire().to_be_bytes());
        header[2] = 1;
        header[5] = 1;
        header[11] = 1;
        tail[1..3].copy_from_slice(&self.family.kind().wire().to_be_bytes());
        tail[3..5].copy_from_slice(&records::Class::IN.wire().to_be_bytes());
        tail[6..8].copy_from_slice(&records::Kind::OPT.wire().to_be_bytes());
        tail[8..10].copy_from_slice(&EDNS_PAYLOAD.to_be_bytes());
    }

    fn name(first: &mut u8, name: &mut [u8]) {
        let mut label = 0;
        for byte in name.iter_mut().rev() {
            if *byte == b'.' {
                *byte = label;
                label = 0;
            } else {
                label += 1;
            }
        }
        *first = label;
    }
}

const _: () = {
    assert!(MAX_QUERY_BYTES <= LEGACY_DATAGRAM_BYTES);
    assert!(MAX_STREAM_FRAME_BYTES <= u16::MAX as usize);
    assert!(cookies::MAX_SERVER_BYTES <= u16::MAX as usize);
    assert!(
        mem::size_of::<Datagram>()
            == mem::size_of::<pool::Cursor>() + 2 * mem::align_of::<pool::Cursor>()
    );
    assert!(mem::size_of::<inline::Bytes<MAX_STREAM_FRAME_BYTES, u16>>() == 286);
};
