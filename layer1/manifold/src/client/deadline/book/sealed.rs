use crate::{
    client::deadline::book::{Book, Entry},
    network::{conn::slot::types, wire},
};
use dope_core::driver::route::Identity;

pub(super) fn entry<'a, 'd, ID: Identity>(
    owner: &'a mut Book<'d, ID>,
    source: &types::Control<'_, 'd, ID, impl wire::Spec>,
) -> Entry<'a, 'd, ID> {
    // SAFETY: the book belongs to this primary pool. Close clears the timer before releasing the row.
    unsafe { owner.entries.entry(source) }
}
