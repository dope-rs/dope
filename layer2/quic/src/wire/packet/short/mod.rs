use o3::{buffer::bytes::scope, mem::Rejected};
use std::num::NonZero;

use crate::wire::packet::{cid, header, long};

mod sealed;
pub(crate) use sealed::Unsealed;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Reject {
    Underflow { actual: usize, required: usize },
    Type { first: u8 },
    Fixed { first: u8 },
}

type Header<P> = scope::Fixed<P, { header::SAMPLE_OFFSET }, { header::SAMPLE_LEN }>;

pub struct Protected<P: long::Buffer>(Header<P>);

impl<P: long::Buffer> Protected<P> {
    pub fn parse(packet: P, cid_len: cid::Len) -> Result<Self, Rejected<P, Reject>> {
        let at = NonZero::<usize>::MIN.saturating_add(cid_len.end() - 1);
        if let Err(error) = Self::validate(packet.as_ref(), at.get()) {
            return Err(Rejected::new(packet, error));
        }
        match Header::try_at(packet, at) {
            Ok(header) => Ok(Self(header)),
            Err(packet) => {
                let actual = packet.as_ref().len();
                Err(Rejected::new(
                    packet,
                    Reject::Underflow {
                        actual,
                        required: at.get() + header::SAMPLE_END,
                    },
                ))
            }
        }
    }

    fn validate(bytes: &[u8], pn_at: usize) -> Result<(), Reject> {
        let Some(&first) = bytes.first() else {
            return Err(Reject::Underflow {
                actual: 0,
                required: 1,
            });
        };
        if first & super::FORM_LONG != 0 {
            return Err(Reject::Type { first });
        }
        if first & super::FIXED_BIT == 0 {
            return Err(Reject::Fixed { first });
        }
        if bytes.get(1..pn_at).is_none() {
            return Err(Reject::Underflow {
                actual: bytes.len(),
                required: pn_at,
            });
        }
        Ok(())
    }

    pub(crate) fn into_header(self) -> Header<P> {
        self.0
    }
}
