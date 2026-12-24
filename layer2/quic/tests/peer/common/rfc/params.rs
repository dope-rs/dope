use crate::common::rfc;

/// transport parameters (RFC 9000, 18.2)
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Params {
    pub(crate) ids: rfc::Ids,
    /// milliseconds
    pub(crate) idle: u64,
    pub(crate) mtu: u64,
    pub(crate) data: u64,
    pub(crate) stream: [u64; 3],
    pub(crate) count: [u64; 2],
    /// ack_delay_exponent and max_ack_delay
    pub(crate) ack: (u64, u64),
    pub(crate) datagram: u64,
}

impl Params {
    pub(crate) const NONE: Self = Self {
        ids: rfc::Ids {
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
        ack: (3, 25),
        datagram: 0,
    };

    pub(crate) fn write(&self) -> Vec<u8> {
        use crate::common::rfc::number::{block, put};
        let mut out = Vec::new();
        let ids = [
            (0, self.ids.first),
            (15, self.ids.own),
            (16, self.ids.retry),
        ];
        for (kind, id) in ids {
            if let Some(id) = id {
                put(&mut out, kind);
                block(&mut out, id.as_ref());
            }
        }
        if let Some(token) = &self.ids.reset {
            put(&mut out, 2);
            block(&mut out, token);
        }
        let [bi, other, uni] = self.stream;
        let numbers = [
            (1, self.idle, 0),
            (3, self.mtu, 65527),
            (4, self.data, 0),
            (5, bi, 0),
            (6, other, 0),
            (7, uni, 0),
            (8, self.count[0], 0),
            (9, self.count[1], 0),
            (10, self.ack.0, 3),
            (11, self.ack.1, 25),
            (14, self.ids.most, 2),
            (32, self.datagram, 0),
        ];
        for (kind, value, absent) in numbers {
            if value != absent {
                let mut field = Vec::new();
                put(&mut field, value);
                put(&mut out, kind);
                block(&mut out, &field);
            }
        }
        out
    }

    /// reads parameters written by dope-quic: no duplicates, unknown ones or default values
    pub(crate) fn read(mut raw: &[u8]) -> Self {
        use std::collections::BTreeSet;
        let mut all = Self::NONE;
        let mut seen = BTreeSet::new();
        while !raw.is_empty() {
            use crate::common::rfc::number::{part, short};
            let kind = short(&mut raw);
            assert!(seen.insert(kind), "{kind} twice");
            let mut field = part(&mut raw);
            let id = match kind {
                0 => Some(&mut all.ids.first),
                15 => Some(&mut all.ids.own),
                16 => Some(&mut all.ids.retry),
                _ => None,
            };
            if let Some(id) = id {
                use crate::common::rfc::Cid;
                *id = Some(Cid::new(field));
                continue;
            }
            match kind {
                2 => all.ids.reset = Some(*field.as_array().expect("a token")),
                _ => {
                    let value = short(&mut field);
                    let place = match kind {
                        1 => &mut all.idle,
                        3 => &mut all.mtu,
                        4 => &mut all.data,
                        5..=7 => &mut all.stream[kind as usize - 5],
                        8 | 9 => &mut all.count[kind as usize - 8],
                        10 => &mut all.ack.0,
                        11 => &mut all.ack.1,
                        14 => &mut all.ids.most,
                        _ => {
                            assert_eq!(kind, 32, "no parameter of ours");
                            &mut all.datagram
                        }
                    };
                    assert_ne!(*place, value, "{kind} need not be said");
                    *place = value;
                    assert!(field.is_empty(), "{kind} is longer than its number");
                }
            }
        }
        all
    }
}
