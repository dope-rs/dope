use crate::runtime::routing::LocalRoute;

pub struct Parts<'g, R: LocalRoute>(
    pub(in crate::runtime) R::Native<'g>,
    pub(in crate::runtime) R,
);
