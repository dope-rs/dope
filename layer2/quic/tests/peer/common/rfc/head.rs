use crate::common::rfc;
use std::ops;

/// a packet header (RFC 9000, 17)
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Head {
    Short,
    Long {
        level: rfc::Level,
        to: rfc::Cid,
        from: rfc::Cid,
        token: ops::Range<usize>,
        /// from the packet number on
        body: ops::Range<usize>,
    },
    Retry {
        to: rfc::Cid,
        from: rfc::Cid,
        token: ops::Range<usize>,
    },
    Versions {
        to: rfc::Cid,
        from: rfc::Cid,
        list: ops::Range<usize>,
    },
}

impl Head {
    /// reads a header written by dope-quic
    pub(crate) fn read(packet: &[u8]) -> Self {
        use crate::common::rfc::number::{number, take};
        let mut input = packet;
        let first = take(&mut input, 1)[0];
        if first & 0x80 == 0 {
            assert_eq!(first & 0x40, 0x40, "the fixed bit");
            return Self::Short;
        }
        let version = take(&mut input, 4);
        let [to, from] = [(); 2].map(|()| {
            let count = take(&mut input, 1)[0];
            rfc::Cid::new(take(&mut input, count.into()))
        });
        let at = |input: &[u8]| packet.len() - input.len();
        let start = at(input);
        if version == [0; 4] {
            let list = start..packet.len();
            return Self::Versions { to, from, list };
        }
        assert_eq!(version, [0, 0, 0, 1], "the version");
        assert_eq!(first & 0x40, 0x40, "the fixed bit");
        let mut token = 0..0;
        let level = match first & 0x30 {
            0 => {
                let count = number(&mut input).0 as usize;
                token = at(input)..at(input) + count;
                take(&mut input, count);
                rfc::Level::Initial
            }
            0x30 => {
                let token = start..packet.len() - 16;
                return Self::Retry { to, from, token };
            }
            kind => {
                assert_eq!(kind, 0x20, "0-RTT");
                rfc::Level::Hand
            }
        };
        let count = number(&mut input).0 as usize;
        let body = at(input)..at(input) + count;
        assert!(body.end <= packet.len(), "longer than its datagram");
        Self::Long {
            level,
            to,
            from,
            token,
            body,
        }
    }

    pub(crate) fn ids(self) -> Option<(rfc::Cid, rfc::Cid)> {
        match self {
            Self::Long { to, from, .. } => Some((to, from)),
            _ => None,
        }
    }

    pub(crate) fn retry(self) -> Option<(rfc::Cid, rfc::Cid, ops::Range<usize>)> {
        match self {
            Self::Retry { to, from, token } => Some((to, from, token)),
            _ => None,
        }
    }

    /// a long header; `count` is the length of number, frames and tag
    pub(crate) fn long(
        level: rfc::Level,
        (to, from): (&rfc::Cid, &rfc::Cid),
        token: &[u8],
        count: usize,
    ) -> Vec<u8> {
        use crate::common::rfc::number::wide;
        let first = if level == rfc::Level::Initial {
            0xc0
        } else {
            0xe0
        };
        let mut page = vec![first, 0, 0, 0, 1];
        for id in [to, from] {
            page.push(id.as_ref().len() as u8);
            page.extend_from_slice(id.as_ref());
        }
        if level == rfc::Level::Initial {
            use crate::common::rfc::number::block;
            block(&mut page, token);
        }
        wide(&mut page, count as u64, 2);
        page
    }
}
