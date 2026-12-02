use crate::wire::packet::header::widths;
use o3::{alloc, buffer::write, mem::Rejected};
use write::{Init as _, Sink as _};

use crate::wire::packet::{cid, header, kind, long};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Reject {
    Underflow { actual: usize, required: usize },
    Type { first: u8 },
    Fixed { first: u8 },
}

pub struct Protected<P: long::Buffer> {
    packet: P,
    cid: cid::Len,
}

impl<P: long::Buffer> Protected<P> {
    pub fn parse(packet: P, cid_len: cid::Len) -> Result<Self, Rejected<P, Reject>> {
        let result = Self::validate(packet.as_ref(), cid_len);
        match result {
            Ok(()) => Ok(Self {
                packet,
                cid: cid_len,
            }),
            Err(error) => Err(Rejected::new(packet, error)),
        }
    }

    fn validate(bytes: &[u8], cid_len: cid::Len) -> Result<(), Reject> {
        let pn_at = cid_len.end();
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
        let end = pn_at + header::SAMPLE_END;
        if end > bytes.len() {
            return Err(Reject::Underflow {
                actual: bytes.len(),
                required: end,
            });
        }
        Ok(())
    }

    pub(crate) fn into_parts(self) -> (P, cid::Len) {
        (self.packet, self.cid)
    }
}

pub(crate) struct Ref<'wire> {
    dcid: cid::Ref<'wire>,
    encoding: widths::Encoding,
    key_phase: bool,
}

impl<'wire> Ref<'wire> {
    pub(crate) const fn new(
        dcid: cid::Ref<'wire>,
        encoding: widths::Encoding,
        phase: bool,
    ) -> Self {
        Self {
            dcid,
            encoding,
            key_phase: phase,
        }
    }

    pub(crate) fn encoded_len(&self) -> usize {
        1 + self.dcid.len() + usize::from(self.encoding.len())
    }

    pub(crate) fn layout(&self) -> header::Layout<kind::OneRtt> {
        header::Layout::new(self.encoding, 1 + self.dcid.len())
    }

    pub(crate) fn prefix<'out>(
        self,
        out: &'out mut Vec<u8>,
        prefix: &[u8],
    ) -> Result<header::Prefix<'out>, alloc::Error> {
        out.clear();
        out.write_slice(prefix)?;
        let layout = self.layout();
        write::Append::new(out).try_init(self)?;
        Ok(header::Prefix::new(out, layout, prefix.len()))
    }
}

// SAFETY: Ref owns stable header fields and retains its DCID borrow. Its
// encoded length is exactly the first byte, DCID and bounded packet number.
unsafe impl o3::buffer::raw::Initializer for Ref<'_> {
    fn len(&self) -> usize {
        self.encoded_len()
    }

    unsafe fn initialize(self, target: &mut [std::mem::MaybeUninit<u8>]) {
        let width = self.encoding.len();
        let number = self.encoding.number().get().to_be_bytes();
        let dcid = self.dcid.into_slice();
        let target = target.as_mut_ptr().cast::<u8>();
        // SAFETY: the caller retains this source's exact disjoint header extent;
        // Encoding stores a width in 1..=4 and its original packet number.
        unsafe {
            target.write(super::FIXED_BIT | (u8::from(self.key_phase) << 2) | (width - 1));
            target
                .add(1)
                .copy_from_nonoverlapping(dcid.as_ptr(), dcid.len());
            target.add(1 + dcid.len()).copy_from_nonoverlapping(
                number.as_ptr().add(8 - usize::from(width)),
                usize::from(width),
            );
        }
    }
}
