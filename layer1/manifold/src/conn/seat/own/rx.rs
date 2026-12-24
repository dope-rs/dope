use dope::queue;

pub enum Rx<'d, F> {
    Home(queue::Loan<'d, F, queue::Page<'d>>),
    Here(queue::Half<'d, F, queue::Send>, queue::Flight<queue::Recv>),
    Ended(queue::Loan<'d, F, queue::Page<'d>>),
    Lent(Option<queue::Flight<queue::Recv>>, bool),
    Gone,
}

impl<'d, F: queue::Own> Rx<'d, F> {
    pub(crate) fn is_out(&self) -> bool {
        matches!(self, Self::Here(..) | Self::Lent(Some(_), _))
    }

    /// whether the peer is heard, now or as soon as it is armed
    pub(crate) fn is_free(&self) -> bool {
        match self {
            Self::Here(..) => true,
            Self::Home(page) => page.rest().is_empty(),
            Self::Ended(_) | Self::Lent(..) | Self::Gone => false,
        }
    }
}
