use crate::conn::stream::state::streams::closed;
use crate::conn::stream::state::streams::closed::half::Number;
use crate::conn::stream::state::streams::closed::storage::{Pool, sealed::index::Index};

pub(in crate::conn::stream::state::streams::closed) fn contains<'owner, L>(
    storage: &'owner Pool,
    mut index: Index<'owner, L>,
    number: Number,
) -> bool {
    if index.raw().is_none() {
        return false;
    }
    let start = number.get();
    let mut end = 0;
    for _ in 0..closed::MAX_LEVELS {
        let Some(node) = storage.get(index.raw()) else {
            return false;
        };
        let search = node.search(start);
        if let Some(key) = search.left() {
            end = node.key(key).end;
        }
        if node.is_leaf() {
            return start < end;
        }
        index = node.child(search.gap()).brand();
    }
    false
}
