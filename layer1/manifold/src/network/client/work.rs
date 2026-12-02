use dope_core::driver::route::indices;

#[derive(Clone, Copy, Eq, PartialEq, dope_gen::WorkGraph)]
#[work(core = ::dope_core)]
#[repr(u8)]
pub(crate) enum Work {
    Discovery,
    Retirement,
}

pub(super) enum Task {
    Discovery,
    Retirement(indices::SlotIndex),
}

impl Work {
    pub(super) fn next<'d, ID, T, R, I, const N: usize, D>(
        graph: &mut WorkGraph,
        controller: &mut crate::service::Pool<'d, ID, T, R, I, N, D>,
        work: dope_core::driver::schedule::maint::Work<'_, 'd>,
        due: bool,
    ) -> Option<Task>
    where
        ID: dope_core::driver::route::Identity,
        T: dope_net::Transport,
        R: crate::service::sync::Policy,
        I: Eq,
        D: crate::service::discover::Driver<'d>,
    {
        let reserved = work.lease()?;
        let mut candidates = *graph;
        for _ in 0..WorkGraph::SLOTS {
            let task = match candidates.take() {
                Work::Discovery => {
                    if due {
                        Some(Task::Discovery)
                    } else {
                        None
                    }
                }
                Work::Retirement => controller.next_retirement().map(Task::Retirement),
            };
            if let Some(task) = task {
                let _ = reserved.into_parts();
                *graph = candidates;
                return Some(task);
            }
        }
        None
    }
}
