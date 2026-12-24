use crate::desk::{self, asks, lanes};
use dope::{file, queue, wake};
use o3::data::line;

/// one lane: its orders, window, owner and peer
pub(crate) struct Crew<'d, U: desk::Pool> {
    /// free order numbers
    pub(crate) free: lanes::Free<U>,
    /// orders whose askers have left
    pub(crate) left: lanes::Bits<U>,
    pub(crate) window: Window<'d>,
    pub(crate) wake: Option<wake::Wake<'d>>,
    /// the line of the asker that keeps it
    pub(crate) own: line::Key<lanes::Stand<'d, U>>,
    pub(crate) pin: Pin<'d, U>,
    pub(crate) peer: lanes::Peer<'d, U>,
}

/// the owner of a lane, with its share for this turn
pub(crate) enum Pin<'d, U: desk::Pool> {
    /// open to its crowd
    Free(lanes::Share),
    /// kept by this asker
    Held(line::Key<asks::Place<'d, U>>, lanes::Share),
    Left(U::Pin),
    Reset,
    Late,
}

/// input of a lane, lent to its readers
pub(crate) struct Window<'d> {
    pub(crate) rx: Option<Rx<'d>>,
    /// questions with an open part of it
    pub(crate) shown: u32,
    /// input waits because it is not next to the part that is open
    pub(crate) stopped: bool,
}

pub(crate) enum Rx<'d> {
    File(queue::Loan<'d, (), file::Job<queue::Loan<'d, (), queue::Page<'d>>>>),
    Page(queue::Loan<'d, (), queue::Page<'d>>),
    Front(queue::Half<'d, (), queue::Send>),
}

impl<'d> Window<'d> {
    pub(crate) const BLANK: Self = Self {
        rx: None,
        shown: 0,
        stopped: false,
    };

    /// keeps the page while it has readers, else returns it
    pub(crate) fn lend(&mut self, rx: Rx<'d>) -> Option<Rx<'d>> {
        if self.shown == 0 {
            Some(rx)
        } else {
            self.rx.replace(rx)
        }
    }

    /// the page, once it has no reader
    pub(crate) fn home(&mut self) -> Option<Rx<'d>> {
        if self.shown == 0 {
            self.rx.take()
        } else {
            None
        }
    }

    #[inline]
    pub(crate) fn bytes(&self, at: u32, len: u32) -> &[u8] {
        use dope_sys::kernel::raw::Native;
        let bytes = match &self.rx {
            Some(Rx::File(job)) => job.memory.get(),
            Some(Rx::Page(page)) => page.get(),
            Some(Rx::Front(front)) => front.get(),
            None => Native::invalid(format_args!("window of {len} at {at}")),
        };
        &bytes[at as usize..][..len as usize]
    }
}

impl<'d, U: desk::Pool> Crew<'d, U> {
    pub(crate) const fn is_kept(&self) -> bool {
        !matches!(self.pin, Pin::Free(_))
    }

    /// the line it serves
    pub(crate) const fn line(&self) -> line::Key<lanes::Stand<'d, U>> {
        match self.pin {
            Pin::Free(_) | Pin::Late => self.peer.group.stand,
            Pin::Held(..) | Pin::Left(_) | Pin::Reset => self.own,
        }
    }

    pub(crate) fn ring(&self) {
        if let Some(wake) = self.wake {
            wake.wake();
        }
    }

    /// tells the lane that the asker of this order has left
    pub(crate) fn went(&mut self, number: Option<u8>) {
        if let Some(number) = number {
            self.left.insert(number);
            self.ring();
        }
    }

    /// a broken lane: the asker that kept it
    pub(crate) fn close(&mut self) -> Option<line::Key<asks::Place<'d, U>>> {
        use std::mem::replace;
        self.wake = None;
        self.window.stopped = false;
        match replace(&mut self.pin, Pin::Free(lanes::Share::NONE)) {
            Pin::Held(at, _) => Some(at),
            _ => None,
        }
    }
}
