use std::ops::ControlFlow;

use dope_core::driver::receive::credit;
use o3::depot::{arena::linked, queue::pool};
use pool::Front;

use crate::network::connection::event;

pub type Vacant<'a, 'd, R = ()> =
    linked::raw::Vacant<event::Completion<'d, R>, linked::raw::Bound<'a, event::Completion<'d, R>>>;

pub trait Ops<'d, R = ()> {
    fn take_credit(&self) -> credit::Take {
        credit::Take::Idle
    }
    fn prepare_pop(&mut self) -> Option<Front<'_, event::Completion<'d, R>, ()>>;
    fn has_queued(&self) -> bool;
    fn park<const CONTROL: bool>(
        &mut self,
        paused: bool,
        follows_queue: bool,
    ) -> ControlFlow<Result<Vacant<'_, 'd, R>, event::ParkError>>;
}

pub trait Write<'d, R = ()>: Ops<'d, R> {
    fn prepare_push(&mut self) -> Option<Vacant<'_, 'd, R>>;
}

impl<'d, R> Ops<'d, R> for &mut () {
    fn prepare_pop(&mut self) -> Option<Front<'_, event::Completion<'d, R>, ()>> {
        None
    }
    fn has_queued(&self) -> bool {
        false
    }
    fn park<const CONTROL: bool>(
        &mut self,
        paused: bool,
        _: bool,
    ) -> ControlFlow<Result<Vacant<'_, 'd, R>, event::ParkError>> {
        if CONTROL && paused {
            ControlFlow::Break(Err(event::ParkError::Unavailable))
        } else {
            ControlFlow::Continue(())
        }
    }
}

impl<'d, R> Ops<'d, R> for pool::raw::Lane<'_, event::Completion<'d, R>> {
    fn prepare_pop(&mut self) -> Option<Front<'_, event::Completion<'d, R>, ()>> {
        self.front_mut()
    }
    fn has_queued(&self) -> bool {
        !self.is_empty()
    }
    fn park<const CONTROL: bool>(
        &mut self,
        paused: bool,
        follows_queue: bool,
    ) -> ControlFlow<Result<Vacant<'_, 'd, R>, event::ParkError>> {
        if paused || (follows_queue && !self.is_empty()) {
            ControlFlow::Break(self.vacant().ok_or(event::ParkError::Full))
        } else {
            ControlFlow::Continue(())
        }
    }
}

impl<'d, R> Write<'d, R> for pool::raw::Lane<'_, event::Completion<'d, R>> {
    fn prepare_push(&mut self) -> Option<Vacant<'_, 'd, R>> {
        self.vacant()
    }
}
