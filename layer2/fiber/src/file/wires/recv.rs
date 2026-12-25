use crate::{
    ask::{self, part},
    file::{self, wires},
};
use std::{pin, task};

/// a packet that is waited for
#[must_use = "a question does nothing unless it is awaited"]
pub struct Recv<'a> {
    pub(super) of: &'a wires::Packets,
    pub(super) read: Option<ask::Asked<ask::Ask<file::Pool, file::Page, ask::Any>>>,
}

impl part::Try for Recv<'_> {
    type Kind = part::Lends;
    type Part = ask::Seat<file::Pool>;
    type Good<'l> = &'l [u8];
    type Owned = Vec<u8>;
    type Bad = file::Fault;

    fn step(
        self: pin::Pin<&mut Self>,
        turn: &mut crate::Turn<'_>,
    ) -> task::Poll<Result<Self::Part, file::Fault>> {
        use std::task::ready;
        let Self { of, read } = self.get_mut();
        let next = read.get_or_insert_with(|| {
            let late = of.late.borrow_mut().pop();
            late.unwrap_or_else(|| of.next())
        });
        let packet = ready!(pin::Pin::new(next).step(turn));
        *read = None;
        task::Poll::Ready(packet)
    }

    fn lend<'l>(
        packet: Self::Part,
        turn: &mut crate::Turn<'_>,
        loan: crate::Loan<'l>,
    ) -> Result<&'l [u8], file::Fault> {
        packet.lend::<file::Page>(turn, loan)
    }

    fn to_owned(packet: &[u8]) -> Result<Vec<u8>, file::Fault> {
        Ok(packet.into())
    }
}

impl Drop for Recv<'_> {
    fn drop(&mut self) {
        self.of.late.borrow_mut().extend(self.read.take());
    }
}
