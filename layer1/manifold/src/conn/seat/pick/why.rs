use crate::conn::seat;
use dope::queue;

type Came<'d, N, P> = queue::Came<'d, seat::Lent<N, P>>;

/// why a row gets a turn, known where the turn is called
pub trait Why<'d, N, P>: Sized {
    const LANDS: bool = false;
    const RUNG: bool = false;
    const LATE: bool = false;

    fn came(self) -> Option<Came<'d, N, P>> {
        None
    }
}

pub(crate) struct Lands<'d, N, P>(pub(super) Came<'d, N, P>);

pub(crate) struct Rung;

pub(crate) struct Late;

impl<'d, N, P> Why<'d, N, P> for Lands<'d, N, P> {
    const LANDS: bool = true;

    fn came(self) -> Option<Came<'d, N, P>> {
        Some(self.0)
    }
}

impl<N, P> Why<'_, N, P> for Rung {
    const RUNG: bool = true;
}

impl<N, P> Why<'_, N, P> for Late {
    const LATE: bool = true;
}
