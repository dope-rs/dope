use crate::queue::{self, sealed::rows};
use o3::proof::region;
use std::{marker, ops};

/// out of reach while the kernel holds it
///
/// ```compile_fail,E0382
/// use dope::queue::{Connect, Loan, One, Peer, Slot, Slots, Tag};
///
/// fn connect<'d>(peer: Loan<'d, Tag<1>, Peer>, slots: Slots<'_, 'd, One>, to: Slot<'d>) {
///     let _ = peer.submit::<Connect, _>(slots, to);
///     peer.address();
/// }
/// ```
#[repr(transparent)]
pub struct Loan<'d, F, T> {
    pub(in crate::queue) row: &'d mut T,
    pub(in crate::queue) field: marker::PhantomData<region::Sprout<'d, F>>,
}

impl<'d, F, T> Loan<'d, F, T> {
    pub fn hide(self) -> Loan<'d, (), T> {
        Loan {
            row: self.row,
            field: marker::PhantomData,
        }
    }
}

impl<'d, F: queue::Field, T> Loan<'d, F, T> {
    pub fn submit<'q, K: rows::Kind, C: queue::More>(
        self,
        slots: queue::Slots<'q, 'd, C>,
        to: K::To<'d>,
    ) -> (queue::Flight<K>, queue::Slots<'q, 'd, C::Less>)
    where
        T: rows::Lend<K>,
    {
        use crate::queue::sealed::slots::Ask;
        use std::ptr::from_mut;
        let row: &'d mut T = self.row;
        let word = rows::word::<F>(K::OP, from_mut(row).addr() as u64);
        let ask = Ask::<K>::new(row.lend(), to);
        if const {
            use crate::queue::Row;
            K::OP & Row::LENT == 0
        } {
            slots.push::<_, false>(ask, word)
        } else {
            slots.push::<_, true>(ask, word)
        }
    }
}

impl<F, T> rows::Place<T> for Loan<'_, F, T> {
    fn addr(&self) -> usize {
        use std::ptr::from_ref;
        from_ref(&*self.row).addr()
    }
}

impl<F, T: AsRef<[u8]>> AsRef<[u8]> for Loan<'_, F, T> {
    fn as_ref(&self) -> &[u8] {
        self.row.as_ref()
    }
}

impl<F, T> ops::Deref for Loan<'_, F, T> {
    type Target = T;

    fn deref(&self) -> &T {
        self.row
    }
}

impl<F, T> ops::DerefMut for Loan<'_, F, T> {
    fn deref_mut(&mut self) -> &mut T {
        self.row
    }
}

const _: () = {
    use crate::queue::Tag;
    assert!(size_of::<Loan<'_, Tag<0>, u64>>() == size_of::<usize>());
    assert!(size_of::<Option<Loan<'_, Tag<0>, u64>>>() == size_of::<usize>());
};
