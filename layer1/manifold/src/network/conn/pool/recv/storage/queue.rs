use o3::depot::arena::linked;
use std::ops::ControlFlow;

use dope_core::driver::receive::credit;
use o3::depot::queue::pool;
use pool::Front;

use crate::network::conn::event;

pub trait Ops<'lane, 'd: 'lane, R: 'lane = ()> {
    fn events(&mut self) -> Option<&mut pool::raw::Lane<'lane, event::Completion<'d, R>>> {
        None
    }

    fn take_credit(&self) -> credit::Take {
        credit::Take::Idle
    }

    fn prepare_pop<'a>(&'a mut self) -> Option<Front<'a, event::Completion<'d, R>, ()>>
    where
        'lane: 'a,
    {
        self.events()?.front_mut()
    }

    fn has_queued(&self) -> bool {
        false
    }

    fn park<'a, const CONTROL: bool>(
        &'a mut self,
        paused: bool,
        ordered: bool,
    ) -> ControlFlow<
        Result<
            linked::raw::Vacant<
                event::Completion<'d, R>,
                linked::raw::Bound<'a, event::Completion<'d, R>>,
            >,
            event::ParkError,
        >,
    >
    where
        'lane: 'a,
    {
        match self.events() {
            Some(lane) if paused || (ordered && !lane.is_empty()) => {
                ControlFlow::Break(lane.vacant().ok_or(event::ParkError::Full))
            }
            None if CONTROL && paused => ControlFlow::Break(Err(event::ParkError::Unavailable)),
            _ => ControlFlow::Continue(()),
        }
    }
}

impl<'a, 'd: 'a, R: 'a> Ops<'a, 'd, R> for &'a mut () {}

impl<'a, 'd: 'a, R: 'a> Ops<'a, 'd, R> for pool::raw::Lane<'a, event::Completion<'d, R>> {
    fn events(&mut self) -> Option<&mut pool::raw::Lane<'a, event::Completion<'d, R>>> {
        Some(self)
    }

    fn has_queued(&self) -> bool {
        !self.is_empty()
    }
}
