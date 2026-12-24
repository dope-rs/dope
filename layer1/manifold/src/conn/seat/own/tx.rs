use crate::{conn::seat, io};
use dope::queue;
use dope_sys::ring;

pub(crate) enum Tx<'d, F> {
    Home(queue::Loan<'d, F, queue::Page<'d>>),
    Page(
        queue::Half<'d, F, queue::Recv>,
        queue::Flight<queue::Send>,
        io::Step,
    ),
    Flying(
        queue::Half<'d, F, queue::Recv>,
        queue::Flight<queue::Haul>,
        u32,
        io::Step,
    ),
    Alone(
        queue::Loan<'d, F, queue::Page<'d>>,
        queue::Flight<queue::Haul>,
        u32,
        io::Step,
    ),
    Gone,
}

impl<'d, F: queue::Field> Tx<'d, F> {
    pub(crate) fn answer(&mut self) -> Option<&mut io::Step> {
        match self {
            Self::Page(.., step) | Self::Flying(.., step) | Self::Alone(.., step) => Some(step),
            _ => None,
        }
    }

    pub(crate) fn is_out(&self) -> bool {
        matches!(self, Self::Page(..) | Self::Flying(..) | Self::Alone(..))
    }

    /// joins the halves of the page, reset if all was sent
    pub(crate) fn join(
        front: queue::Half<'d, F, queue::Send>,
        tail: queue::Half<'d, F, queue::Recv>,
        pages: &queue::Lane<'d, F, queue::Page<'d>>,
    ) -> queue::Loan<'d, F, queue::Page<'d>> {
        let mut page = front.join(tail, pages);
        if page.rest().is_empty() {
            page.mark(0..0);
        }
        page
    }

    pub(crate) fn sent(
        &mut self,
        front: queue::Half<'d, F, queue::Send>,
        pages: &queue::Lane<'d, F, queue::Page<'d>>,
        sent: Result<u32, ring::Transfer>,
        short: bool,
    ) -> seat::Landed {
        use std::mem::replace;
        let Self::Page(tail, _, step) = replace(self, Self::Gone) else {
            use dope_sys::kernel::raw::Native;
            Native::invalid(format_args!("unarmed send"))
        };
        let page = Self::join(front, tail, pages);
        self.home(page, step, sent, short)
    }

    pub(crate) fn home(
        &mut self,
        page: queue::Loan<'d, F, queue::Page<'d>>,
        step: io::Step,
        sent: Result<u32, ring::Transfer>,
        short: bool,
    ) -> seat::Landed {
        use crate::conn::seat::failed;
        let again = matches!(step, io::Step::Again(_)) && page.rest().is_empty();
        *self = Self::Home(page);
        match sent {
            Err(e) => failed(e),
            Ok(_) => seat::Landed::Sent((!again).then_some(step), short),
        }
    }
}
