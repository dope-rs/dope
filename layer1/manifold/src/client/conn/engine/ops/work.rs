use crate::service::sync::State as _;
use crate::service::{self, discover, sync};
use dope_core::driver::route::indices;
use dope_core::driver::{route::Identity, schedule::maint};

#[derive(Clone, Copy, Eq, PartialEq, dope_gen::WorkGraph)]
#[work(core = ::dope_core)]
#[repr(u8)]
pub(crate) enum Work {
    Discovery,
    Retirement,
}

pub(in crate::client::conn::engine) enum Action {
    Discovery,
    Retirement(indices::SlotIndex),
}

impl Work {
    pub(in crate::client::conn::engine) fn next<'d, ID, T, R, I, const N: usize, D>(
        graph: &mut WorkGraph,
        pool: &mut service::Pool<'d, ID, T, R, I, N, D>,
        work: maint::Work<'_, 'd>,
        due: bool,
    ) -> Option<Action>
    where
        ID: Identity,
        T: dope_net::Transport,
        R: sync::Policy,
        I: Eq,
        D: discover::Driver<'d>,
    {
        let reserved = work.lease()?;
        let mut next = *graph;
        for _ in 0..WorkGraph::SLOTS {
            let action = match next.take() {
                Work::Discovery => {
                    if due {
                        Some(Action::Discovery)
                    } else {
                        None
                    }
                }
                Work::Retirement => pool.retirements.next().map(Action::Retirement),
            };
            if let Some(action) = action {
                let _ = reserved.into_parts();
                *graph = next;
                return Some(action);
            }
        }
        None
    }
}
