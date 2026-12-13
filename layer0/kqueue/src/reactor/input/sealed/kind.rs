use crate::reactor::read;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::reactor::input) enum Kind<A = (), D = ()> {
    Accept(A),
    Recv,
    Message(D),
}

impl<A, D> Kind<A, D> {
    pub(in crate::reactor::input) fn tag(&self) -> Kind {
        match self {
            Self::Accept(_) => Kind::Accept(()),
            Self::Recv => Kind::Recv,
            Self::Message(_) => Kind::Message(()),
        }
    }

    pub(in crate::reactor::input) fn family(&self) -> read::Family {
        match self {
            Self::Accept(_) => read::Family::Accept,
            Self::Recv | Self::Message(_) => read::Family::Recv,
        }
    }

    pub(in crate::reactor::input) fn operation<C: read::Context>(&self) -> C::Operation {
        match self {
            Self::Accept(_) => C::ACCEPT,
            Self::Recv => C::RECV,
            Self::Message(_) => C::MESSAGE,
        }
    }
}
