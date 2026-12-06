use crate::wire::packet::{self, cid, decode, short};
use o3::buffer::{self, bytes::bounded};
use std::{mem::MaybeUninit, slice};

#[derive(Clone, Copy)]
pub(super) struct Ends {
    dcid: u8,
    scid: u8,
}

#[derive(Clone, Copy)]
pub(super) struct Ids<'wire> {
    input: &'wire [u8],
    ends: Ends,
}

fn end(input: &[u8], offset: u8) -> Result<u8, decode::Error> {
    let start = usize::from(offset) + 1;
    let size = *input
        .get(usize::from(offset))
        .ok_or(decode::Error::Underflow {
            actual: input.len(),
            required: start,
        })?;
    let len = cid::Len::try_from(size).map_err(decode::Error::Cid)?;
    let end = start + usize::from(len.get());
    if end > input.len() {
        return Err(decode::Error::Underflow {
            actual: input.len(),
            required: end,
        });
    }
    Ok(end as u8)
}

impl<'wire> Ids<'wire> {
    pub(super) fn decode(input: &'wire [u8]) -> Result<Self, decode::Error> {
        let dcid = end(input, 5)?;
        let scid = end(input, dcid)?;
        Ok(Self {
            input,
            ends: Ends { dcid, scid },
        })
    }

    pub(super) const fn bytes(self) -> &'wire [u8] {
        self.input
    }

    pub(super) const fn ends(self) -> Ends {
        self.ends
    }

    pub(super) const fn end(self) -> usize {
        self.ends.scid as usize
    }

    const fn id(self, start: u8, end: u8) -> cid::Ref<'wire> {
        // SAFETY: decode admitted both ordered boundaries and their protocol length in this input.
        let bytes = unsafe {
            slice::from_raw_parts(
                self.input.as_ptr().add(start as usize),
                (end - start) as usize,
            )
        };
        cid::Ref(unsafe { bounded::raw::Input::new(bytes) }.into_prefix())
    }

    pub(super) const fn dcid(self) -> cid::Ref<'wire> {
        self.id(6, self.ends.dcid)
    }

    pub(super) const fn scid(self) -> cid::Ref<'wire> {
        self.id(self.ends.dcid + 1, self.ends.scid)
    }

    pub(super) fn tail(self) -> &'wire [u8] {
        // SAFETY: both IDs precede this suffix in the admitted input.
        unsafe { self.input.get_unchecked(self.end()..) }
    }
}

/// # Safety
/// Both ends must come from decoding this same packet prefix, whose CID bytes remain unchanged.
pub(super) unsafe fn restore(input: &[u8], ends: Ends) -> Ids<'_> {
    Ids { input, ends }
}

// SAFETY: Source retains its prefix and Ref holds an admitted CID and number width.
unsafe impl<P: buffer::raw::Source> buffer::raw::Initializer for short::Ref<'_, P> {
    fn len(&self) -> usize {
        self.prefix.as_ref().len() + 1 + self.dcid.len() + usize::from(self.encoding.len())
    }

    unsafe fn initialize(self, target: &mut [MaybeUninit<u8>]) {
        use buffer::raw::IteratorExt as _;

        let width = self.encoding.len();
        let first = packet::FIXED_BIT | (u8::from(self.phase) << 2) | (width - 1);
        let number = self.encoding.number().get().to_be_bytes();
        let parts = [
            self.prefix.as_ref(),
            &[first],
            self.dcid.into_slice(),
            &number[8 - usize::from(width)..],
        ];
        // SAFETY: the caller admitted the exact summed length and the target is disjoint.
        unsafe { parts.copy_to(target.as_mut_ptr().cast()) };
    }
}

const _: () = {
    assert!(5 + 2 * (1 + packet::MAX_CONNECTION_ID_LEN) <= u8::MAX as usize);
    assert!(size_of::<Ends>() == 2);
};
