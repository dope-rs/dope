use o3::depot::{self, queue::round::set};

use crate::service::pool::{
    MemberKey,
    members::{Occupied, Records},
};

pub(in crate::service::pool::members) mod queue;

pub(super) fn contains<I, A>(records: &Records<I, A>, member: MemberKey) -> bool {
    // SAFETY: the issuing pool keeps the physical slot even after the member's generation expires.
    set::Set::contains(unsafe { depot::raw::Proof::new((records, member.0)) })
}

pub(super) fn entry<I, A>(
    records: &mut Records<I, A>,
    member: MemberKey,
) -> Option<Occupied<'_, I, A>> {
    // SAFETY: only this pool issues its member keys. o3 classifies stale generations.
    set::Set::try_entry(unsafe { depot::raw::Proof::new((records, member.0)) }).ok()
}
