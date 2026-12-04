use {dope_net::link::egress::data, o3::buffer::Residency, std::cell::Cell};

pub struct Counted<'a>(pub &'a Cell<Option<u32>>);

impl Drop for Counted<'_> {
    fn drop(&mut self) {
        self.0
            .set(self.0.get().and_then(|count| count.checked_add(1)));
    }
}

pub struct Owner {
    pub resident: usize,
}

impl AsRef<[u8]> for Owner {
    fn as_ref(&self) -> &[u8] {
        b"x"
    }
}

impl Residency for Owner {
    fn resident(&self) -> usize {
        self.resident
    }
}

impl AsRef<[u8]> for Counted<'_> {
    fn as_ref(&self) -> &[u8] {
        b"x"
    }
}
impl Residency for Counted<'_> {
    fn resident(&self) -> usize {
        0
    }
}
unsafe impl<'d, 'a: 'd> data::raw::Contiguous<'d> for Counted<'a> {}
unsafe impl<'d> data::raw::Contiguous<'d> for Owner {}
