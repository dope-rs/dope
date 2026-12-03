#[must_use = "a decoded descriptor return must be bound to its owning domain"]
#[repr(transparent)]
pub struct Returned(pub(super) u64);

impl From<u64> for Returned {
    fn from(raw: u64) -> Self {
        Self(raw)
    }
}
