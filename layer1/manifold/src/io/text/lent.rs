use o3::data::bytes;

/// memory that a wire borrows until its turn is over
pub enum Lent<'w, L> {
    Load(bytes::Rest<L>),
    Came(&'w [u8]),
}

impl<L: AsRef<[u8]>> AsRef<[u8]> for Lent<'_, L> {
    fn as_ref(&self) -> &[u8] {
        match self {
            Self::Load(rest) => rest.as_ref(),
            Self::Came(bytes) => bytes,
        }
    }
}
