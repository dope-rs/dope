use std::pin;

use crate::{
    driver::schedule::{app, ready::task::owner},
    executor::task::context::wake,
    executor::task::storage::{
        fixed::schedule::{Storage, queue, ready::raw, result::Selection},
        scope::Scope,
    },
};

impl<'d, F, D, T: Copy, Source: Copy> Storage<'d, F, D, T, Source> {
    pub fn wake(self: pin::Pin<&mut Self>, scope: owner::Scope<Source>) {
        let _ = self.try_wake(scope);
    }

    pub fn try_wake(self: pin::Pin<&mut Self>, scope: owner::Scope<Source>) -> queue::Wake {
        let storage = self.project();
        let Some((index, wake)) = storage.queue.into_ref().front(scope) else {
            return queue::Wake::Idle;
        };
        // SAFETY: the private queue front retains this storage's occupied task.
        let entry = unsafe { raw::entry(storage.slots, index) }.into_value();
        wake::RootWaker::from(entry.as_ref().project_ref().binding.parent()).wake();
        wake
    }
}

impl<'s, 'a, 'd, F, D, T: Copy, Source> Scope<'s, pin::Pin<&'a mut Storage<'d, F, D, T, Source>>> {
    pub fn owners(self: pin::Pin<&Self>) -> pin::Pin<&queue::Owned<'d, Source>> {
        self.get_ref().source.as_ref().owners()
    }
}

impl<'s, 'a, 'd, F, D, T: Copy, Source: Copy>
    Scope<'s, pin::Pin<&'a mut Storage<'d, F, D, T, Source>>>
{
    pub fn select<'plane, 'turn>(
        self: pin::Pin<&'plane mut Self>,
        scope: owner::Scope<Source>,
        work: app::Work<'turn, 'd>,
    ) -> Selection<'plane, 'turn, 'd, F, T, Source> {
        self.get_mut().source.as_mut().select(scope, work)
    }

    pub fn wake(self: pin::Pin<&mut Self>, scope: owner::Scope<Source>) {
        self.get_mut().source.as_mut().wake(scope);
    }

    pub fn try_wake(self: pin::Pin<&mut Self>, scope: owner::Scope<Source>) -> queue::Wake {
        self.get_mut().source.as_mut().try_wake(scope)
    }
}
