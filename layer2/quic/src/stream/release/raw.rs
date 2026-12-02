use std::convert::Infallible;

use o3::buffer::{
    hold::evidence,
    segments,
};
use o3::mem::slot;

pub trait Dispatch: evidence::Mode {
    /// # Safety
    /// The original admitted batch owns this value and its representable final sums.
    unsafe fn retained(
        proof: &mut Self::Projection,
        source: slot::Occupied<'_, segments::raw::Data<'_, (), Infallible>>,
    );

    /// # Safety
    /// These are the exact nonempty owner's sizes in the original admitted batch.
    unsafe fn owned(proof: &mut Self::Projection, logical: usize, resident: usize);

    /// # Safety
    /// Offset is below this unchanged owner's length; final sums stay representable.
    unsafe fn pop(
        source: &mut segments::raw::Data<'_, (), Infallible>,
        offset: &mut usize,
        proof: &mut Self::Projection,
    ) -> (usize, usize);
}

impl Dispatch for evidence::Off {
    unsafe fn retained(
        _: &mut Self::Projection,
        source: slot::Occupied<'_, segments::raw::Data<'_, (), Infallible>>,
    ) {
        drop(source);
    }

    unsafe fn owned(_: &mut Self::Projection, _: usize, _: usize) {}

    unsafe fn pop(
        source: &mut segments::raw::Data<'_, (), Infallible>,
        offset: &mut usize,
        _: &mut Self::Projection,
    ) -> (usize, usize) {
        unsafe { segments::raw::Data::pop_prefix::<0>(source, offset, []) }
    }
}

impl Dispatch for evidence::On {
    unsafe fn retained(
        proof: &mut Self::Projection,
        source: slot::Occupied<'_, segments::raw::Data<'_, (), Infallible>>,
    ) {
        unsafe { segments::raw::Data::release(source, proof) };
    }

    unsafe fn owned(proof: &mut Self::Projection, logical: usize, resident: usize) {
        proof.logical_bytes += logical;
        proof.resident_bytes += resident;
        proof.owners += 1;
    }

    unsafe fn pop(
        source: &mut segments::raw::Data<'_, (), Infallible>,
        offset: &mut usize,
        proof: &mut Self::Projection,
    ) -> (usize, usize) {
        unsafe { segments::raw::Data::pop_prefix::<1>(source, offset, [proof]) }
    }
}
