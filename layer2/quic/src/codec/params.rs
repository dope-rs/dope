use crate::{codec, packet, path, stream};

const FIRST: u64 = 0;
const IDLE: u64 = 1;
const RESET: u64 = 2;
const MTU: u64 = 3;
const DATA: u64 = 4;
const LOCAL: u64 = 5;
const REMOTE: u64 = 6;
const UNI: u64 = 7;
const PAIRS: u64 = 8;
const SINGLES: u64 = 9;
const EXPONENT: u64 = 10;
const DELAY: u64 = 11;
const FIXED: u64 = 12;
const ADDRESS: u64 = 13;
const MOST: u64 = 14;
const OWN: u64 = 15;
const RETRY: u64 = 16;
const DATAGRAM: u64 = 32;

/// transport parameters (RFC 9000, 18.2)
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Params {
    pub(crate) ids: codec::Ids,
    /// milliseconds
    pub(crate) idle: u64,
    pub(crate) mtu: u64,
    pub(crate) data: u64,
    pub(crate) stream: [u64; 3],
    pub(crate) count: [u64; 2],
    pub(crate) ack: (u8, u16),
    pub(crate) datagram: u64,
}

impl Params {
    pub(crate) const NONE: Self = Self {
        ids: codec::Ids {
            first: None,
            own: None,
            retry: None,
            reset: None,
            most: 2,
        },
        idle: 0,
        mtu: 65527,
        data: 0,
        stream: [0; 3],
        count: [0; 2],
        ack: (path::Seen::EXPONENT, path::Seen::DELAY),
        datagram: 0,
    };

    pub(crate) fn write(&self) -> Vec<u8> {
        let ids = &self.ids;
        let none = &Self::NONE;
        let mut out = Vec::with_capacity(3 * (packet::Cid::MOST + 2) + 18 + 12 * 10 + 2);
        if let Some(id) = &ids.first {
            block(&mut out, FIRST, id.as_ref());
        }
        number(&mut out, IDLE, self.idle, 0);
        if let Some(bytes) = &ids.reset {
            block(&mut out, RESET, bytes);
        }
        number(&mut out, MTU, self.mtu, none.mtu);
        number(&mut out, DATA, self.data, 0);
        let fields = [LOCAL, REMOTE, UNI, PAIRS, SINGLES];
        for (id, &value) in fields
            .into_iter()
            .zip(self.stream.iter().chain(&self.count))
        {
            number(&mut out, id, value, 0);
        }
        number(&mut out, EXPONENT, self.ack.0.into(), none.ack.0.into());
        number(&mut out, DELAY, self.ack.1.into(), none.ack.1.into());
        number(&mut out, MOST, ids.most, none.ids.most);
        if let Some(id) = &ids.own {
            block(&mut out, OWN, id.as_ref());
        }
        if let Some(id) = &ids.retry {
            block(&mut out, RETRY, id.as_ref());
        }
        number(&mut out, DATAGRAM, self.datagram, 0);
        out
    }

    pub(crate) fn read(raw: &[u8], side: stream::Side) -> Result<Self, codec::Code> {
        use crate::codec::Reader;
        use o3::store::vector::{Borne, Copied};
        let bad = codec::Code::Params;
        let mut input = Reader::new(raw);
        let mut params = Self::NONE;
        let mut seen = 0_u64;
        let mut large = Borne::<u64, u8, 64, Copied>::blank();
        let mut count = 0;
        while !input.is_empty() {
            if count == 64 {
                return Err(bad);
            }
            count += 1;
            let id = input.varint().map_err(|_short| bad)?.get();
            if id < 64 {
                let bit = 1 << id;
                if seen & bit != 0 {
                    return Err(bad);
                }
                seen |= bit;
            } else {
                if large.as_ref().contains(&id) {
                    return Err(bad);
                }
                large.vacant().map_err(|_full| bad)?.insert(id);
            }
            let bytes = input.block().map_err(|_short| bad)?;
            match id {
                FIRST | RESET | ADDRESS | RETRY if side == stream::Side::Client => return Err(bad),
                FIRST => params.ids.first = Some(packet::Cid::new(bytes).ok_or(bad)?),
                RESET => params.ids.reset = Some(bytes.try_into().map_err(|_size| bad)?),
                FIXED if bytes.is_empty() => {}
                FIXED => return Err(bad),
                ADDRESS => {
                    let len = usize::from(*bytes.get(24).ok_or(bad)?);
                    if !(1..=packet::Cid::MOST).contains(&len) || bytes.len() != 41 + len {
                        return Err(bad);
                    }
                }
                OWN => params.ids.own = Some(packet::Cid::new(bytes).ok_or(bad)?),
                RETRY => params.ids.retry = Some(packet::Cid::new(bytes).ok_or(bad)?),
                IDLE | MTU..=DELAY | MOST | DATAGRAM => {
                    use crate::{path::Width, stream::Id};
                    let mut field = Reader::new(bytes);
                    let value = field.varint().map_err(|_short| bad)?.get();
                    if !field.is_empty() {
                        return Err(bad);
                    }
                    match id {
                        IDLE => params.idle = value,
                        MTU if value >= u64::from(Width::LEAST) => params.mtu = value,
                        DATA => params.data = value,
                        LOCAL..=UNI => params.stream[(id - LOCAL) as usize] = value,
                        PAIRS..=SINGLES if value <= Id::MOST => {
                            params.count[(id - PAIRS) as usize] = value
                        }
                        EXPONENT if value <= 20 => params.ack.0 = value as u8,
                        DELAY if value < 1 << 14 => params.ack.1 = value as u16,
                        MOST if value >= 2 => params.ids.most = value,
                        DATAGRAM => params.datagram = value,
                        _ => return Err(bad),
                    }
                }
                _ => {}
            }
        }
        Ok(params)
    }
}

fn block(out: &mut Vec<u8>, id: u64, bytes: &[u8]) {
    out.extend([id as u8, bytes.len() as u8]);
    out.extend_from_slice(bytes);
}

fn number(out: &mut Vec<u8>, id: u64, value: u64, absent: u64) {
    if value != absent {
        use crate::codec::Varint;
        let (word, size) = Varint::most(value).word();
        block(out, id, &word[..size]);
    }
}
