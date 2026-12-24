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
}
