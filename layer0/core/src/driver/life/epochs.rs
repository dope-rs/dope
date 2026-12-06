//! Native quiescence and retirement owned by the enclosing driver scope.

use std::mem;

/// Native retirement has succeeded for the exact generation being ended.
pub(super) struct Closed {
    pub(super) _seal: (),
}

const _: () = {
    assert!(mem::size_of::<Closed>() == 0);
};
