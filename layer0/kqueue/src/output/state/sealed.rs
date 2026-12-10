use crate::{
    output::state::{State, Vacancy},
    store::hash,
};
use dope_sys::io::reactor::retry;
use o3::depot::{self, map};

pub(super) fn reserve<E: retry::Entry>(
    state: &mut State<E>,
    pending: E,
    key: usize,
) -> Result<Vacancy<'_, E>, E> {
    let Some(map::Entry::Vacant(task)) =
        state.by_target.try_entry(hash(key), |entry| entry.0 == key)
    else {
        return Err(pending);
    };
    let raw = pending.fd() as usize;
    // SAFETY: identical plans and paired commit/remove/clear keep both lengths
    // equal. The retained primary vacancy proves spare secondary capacity.
    let source = unsafe { depot::raw::Proof::new((&mut state.by_fd, task)) };
    let (fd, task) = source.admit(hash(raw), |entry| entry.0 == raw);
    let map::Entry::Vacant(fd) = fd else {
        return Err(pending);
    };
    Ok(Vacancy {
        pending,
        task: (key, task),
        fd: (raw, fd),
    })
}
