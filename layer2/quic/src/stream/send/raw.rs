use std::{convert::Infallible, mem::ManuallyDrop};

use crate::stream::{outbound, send};
use o3::{
    buffer::storage::inline,
    depot::{arena::linked, capacity, raw::Proof},
};

/// # Safety
/// The unchanged input owns at most two native buffers. Demand excludes empty
/// buffers and gives their exact wire, resident, logical-range and node counts.
/// Admission preserves those same owners until publication or disposal.
pub unsafe trait Batch<'d>: Sized {
    type Admitted;
    type Error: Into<send::Overflow>;

    fn demand(&self) -> Result<(usize, usize, usize, capacity::Count), Self::Error>;
    fn admit(self) -> Self::Admitted;

    /// # Safety
    /// The private admission retained this unchanged input with the complete
    /// exact node reservation. Consume every nonempty owner once, without failure.
    unsafe fn publish(
        owner: Self::Admitted,
        nodes: linked::raw::Reserve<send::Buffer<'d>, linked::raw::Bound<'_, send::Buffer<'d>>>,
    ) -> send::Boundary;
}

unsafe impl<'d> Batch<'d> for send::Buffer<'d> {
    type Admitted = Self;
    type Error = Infallible;

    fn demand(&self) -> Result<(usize, usize, usize, capacity::Count), Infallible> {
        let charge = outbound::Charge::for_buffer(self);
        Ok((
            charge.wire_bytes,
            charge.resident_bytes,
            charge.segments,
            capacity::Count::new(u32::from(charge.wire_bytes != 0)),
        ))
    }

    fn admit(self) -> Self {
        self
    }

    unsafe fn publish(
        owner: Self,
        nodes: linked::raw::Reserve<Self, linked::raw::Bound<'_, Self>>,
    ) -> send::Boundary {
        let mut nodes = ManuallyDrop::new(nodes);
        if !owner.is_empty() {
            // SAFETY: this original nonempty owner consumes its one admitted debit.
            linked::raw::Reserve::append(unsafe { Proof::new(&mut nodes) }, owner);
        }
        send::Boundary::More
    }
}

unsafe impl<'d> Batch<'d> for (send::Buffer<'d>, Option<send::Buffer<'d>>, send::Boundary) {
    type Admitted = Self;
    type Error = send::Overflow;

    fn demand(&self) -> Result<(usize, usize, usize, capacity::Count), send::Overflow> {
        let head = outbound::Charge::for_buffer(&self.0);
        let tail = match &self.1 {
            Some(tail) => outbound::Charge::for_buffer(tail),
            None => outbound::Charge::default(),
        };
        let wire = head
            .wire_bytes
            .checked_add(tail.wire_bytes)
            .ok_or(send::Overflow::Wire {
                left: head.wire_bytes,
                right: tail.wire_bytes,
            })?;
        let resident = head.resident_bytes.checked_add(tail.resident_bytes).ok_or(
            send::Overflow::Resident {
                left: head.resident_bytes,
                right: tail.resident_bytes,
            },
        )?;
        Ok((
            wire,
            resident,
            head.segments + tail.segments,
            capacity::Count::new(u32::from(head.wire_bytes != 0) + u32::from(tail.wire_bytes != 0)),
        ))
    }

    fn admit(self) -> Self {
        self
    }

    unsafe fn publish(
        owner: Self,
        nodes: linked::raw::Reserve<send::Buffer<'d>, linked::raw::Bound<'_, send::Buffer<'d>>>,
    ) -> send::Boundary {
        let (head, tail, boundary) = owner;
        let mut nodes = ManuallyDrop::new(nodes);
        if !head.is_empty() {
            linked::raw::Reserve::append(unsafe { Proof::new(&mut nodes) }, head);
        }
        if let Some(tail) = tail {
            if !tail.is_empty() {
                linked::raw::Reserve::append(unsafe { Proof::new(&mut nodes) }, tail);
            }
        }
        boundary
    }
}

unsafe impl<'d> Batch<'d> for inline::Bytes {
    type Admitted = Self;
    type Error = Infallible;

    fn demand(&self) -> Result<(usize, usize, usize, capacity::Count), Infallible> {
        let nonempty = u32::from(!self.is_empty());
        Ok((
            self.len(),
            0,
            nonempty as usize,
            capacity::Count::new(nonempty),
        ))
    }

    fn admit(self) -> Self {
        self
    }

    unsafe fn publish(
        owner: Self,
        nodes: linked::raw::Reserve<send::Buffer<'d>, linked::raw::Bound<'_, send::Buffer<'d>>>,
    ) -> send::Boundary {
        let mut nodes = ManuallyDrop::new(nodes);
        if !owner.is_empty() {
            linked::raw::Reserve::append(
                unsafe { Proof::new(&mut nodes) },
                send::Buffer::Inline(owner),
            );
        }
        send::Boundary::More
    }
}
