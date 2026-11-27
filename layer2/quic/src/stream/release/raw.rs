use o3::buffer::{
    hold::evidence,
    segments::{Source, source},
};
use o3::mem::slot;

pub trait Dispatch: evidence::Mode {
    /// # Safety
    /// The original admitted batch owns this value and its representable final sums.
    unsafe fn retained(proof: &mut Self::Projection, source: slot::Occupied<'_, Source<'_>>);

    /// # Safety
    /// These are the exact nonempty vector's sizes in the original admitted batch.
    unsafe fn owned(proof: &mut Self::Projection, logical: usize, resident: usize);

    /// # Safety
    /// This is the admitted front's exact length; final sums stay representable.
    unsafe fn pop(source: &mut Source<'_>, len: usize, proof: &mut Self::Projection) -> usize;
}

impl Dispatch for evidence::Off {
    unsafe fn retained(_: &mut Self::Projection, source: slot::Occupied<'_, Source<'_>>) {
        drop(source);
    }

    unsafe fn owned(_: &mut Self::Projection, _: usize, _: usize) {}

    unsafe fn pop(source: &mut Source<'_>, len: usize, _: &mut Self::Projection) -> usize {
        unsafe { source::raw::pop_front::<false, 0>(source, len, []) }
    }
}

impl Dispatch for evidence::On {
    unsafe fn retained(proof: &mut Self::Projection, source: slot::Occupied<'_, Source<'_>>) {
        unsafe { source::raw::release(source, proof) };
    }

    unsafe fn owned(proof: &mut Self::Projection, logical: usize, resident: usize) {
        proof.logical_bytes += logical;
        proof.resident_bytes += resident;
        proof.owners += 1;
    }

    unsafe fn pop(source: &mut Source<'_>, len: usize, proof: &mut Self::Projection) -> usize {
        unsafe { source::raw::pop_front::<false, 1>(source, len, [proof]) }
    }
}
