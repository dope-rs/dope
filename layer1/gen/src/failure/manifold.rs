use crate::failure;

pub(crate) enum Manifold {
    Packed,
    Lifetime,
}

impl Manifold {
    pub(super) fn code(&self) -> &str {
        match self {
            Self::Packed => "DopeManifoldPacked",
            Self::Lifetime => "DopeManifoldLifetime",
        }
    }
}

impl From<Manifold> for failure::Kind {
    fn from(kind: Manifold) -> Self {
        Self::Manifold(kind)
    }
}
