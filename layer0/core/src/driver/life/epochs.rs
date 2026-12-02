//! Native quiescence and retirement owned by the enclosing driver scope.

use std::mem;

#[cfg(target_os = "macos")]
use o3::buffer::storage::provided::fixed;

#[cfg(target_os = "macos")]
use crate::Engine;

/// Native retirement has succeeded for the exact generation being ended.
pub(super) struct Closed {
    pub(super) _seal: (),
}

#[cfg(target_os = "macos")]
impl fixed::Release<Engine, crate::Buffer> for Closed {
    fn release(&self, _: &mut Engine, _item: crate::Buffer) {}
}

const _: () = {
    assert!(mem::size_of::<Closed>() == 0);
    #[cfg(target_os = "macos")]
    assert!(
        mem::size_of::<fixed::End<'static, Engine, Closed>>()
            == mem::size_of::<fixed::Loan<'static, Engine>>()
    );
};
