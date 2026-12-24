use crate::wire;
use dope_manifold::desk;
use o3::store::vector;
use std::net;

const ALIASES: usize = 16;
const ALIAS: u16 = 5;

#[derive(Clone, Copy)]
pub struct Half {
    pub ips: vector::Borne<net::IpAddr, u8, { desk::PEERS }, vector::Copied>,
    pub over: u16,
    pub ttl: u32,
}

impl Half {
    pub(super) fn parse(
        mut reader: wire::Reader<'_>,
        question: &wire::Question,
    ) -> Result<Self, crate::Fault> {
        use crate::wire::query::body;
        use std::iter::once;
        let start = reader;
        let [high, low] = reader.take()?;
        if high & 0b1111_1010 != 0b1000_0000 {
            return Err(start.flaw(wire::Why::Flags).into());
        }
        match low & 15 {
            0 => {}
            3 => return Err(crate::Fault::Absent),
            code => return Err(crate::Fault::Code(code)),
        }
        let asked = reader.take()?;
        let count = u16::from_be_bytes(reader.take()?);
        reader.skip(4)?;
        let echo = reader.flaw(wire::Why::Echo);
        if asked != [0, 1] {
            return Err(echo.into());
        }
        let (labels, tail) = body(question);
        let bytes = labels.flat_map(|(count, label)| once(count).chain(label.iter().copied()));
        for byte in bytes.chain(tail) {
            let [other] = reader.take()?;
            if !other.eq_ignore_ascii_case(&byte) {
                return Err(echo.into());
            }
        }
        let (last, ttl) = Self::chain(reader, count)?;
        let mut half = Self {
            ips: vector::Borne::blank(),
            over: 0,
            ttl,
        };
        for _ in 0..count {
            let record = reader.record()?;
            if record.kind != question.kind as u16 || !reader.same(record.owner, last)? {
                continue;
            }
            use crate::wire::Kind;
            let ip = match question.kind {
                Kind::Four => record.data.as_array::<4>().copied().map(net::IpAddr::from),
                Kind::Six => record.data.as_array::<16>().copied().map(net::IpAddr::from),
            }
            .ok_or(wire::Flaw {
                at: record.at,
                why: wire::Why::Data,
            })?;
            half.ttl = half.ttl.min(record.ttl);
            if half.ips.as_ref().contains(&ip) {
                continue;
            }
            match half.ips.vacant() {
                Ok(place) => {
                    place.insert(ip);
                }
                Err(_) => half.over += 1,
            }
        }
        if half.ips.as_ref().is_empty() {
            return Err(crate::Fault::Empty);
        }
        Ok(half)
    }

    fn chain(mut reader: wire::Reader<'_>, count: u16) -> Result<(usize, u32), wire::Flaw> {
        use crate::wire::HEAD;
        let start = reader;
        let mut aliases = vector::Borne::<_, u8, ALIASES, vector::Copied>::blank();
        for _ in 0..count {
            let record = reader.record()?;
            if record.kind == ALIAS {
                let Ok(place) = aliases.vacant() else {
                    return Err(start.flaw(wire::Why::Chain));
                };
                place.insert(record);
            }
        }
        let (mut last, mut ttl) = (HEAD, u32::MAX);
        for _ in 0..=aliases.as_ref().len() {
            let mut next = None;
            for alias in aliases.as_ref() {
                if start.same(alias.owner, last)? {
                    next = Some(alias);
                    break;
                }
            }
            let Some(alias) = next else {
                return Ok((last, ttl));
            };
            (last, ttl) = (alias.at, ttl.min(alias.ttl));
        }
        Err(start.flaw(wire::Why::Chain))
    }
}
