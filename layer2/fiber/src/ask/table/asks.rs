use crate::{
    ask::{self, table::slots},
    mutex,
};
use dope_manifold::{desk, keep, worker};
use std::{mem, ptr};

/// the places where a fiber keeps its questions
pub trait Asks<'d, H: worker::Host>: ask::Places {
    fn slots(host: &H, from: usize) -> Self::Slots;
    fn clear(&mut self, host: &mut H);

    fn is_out(&self, _: &mut H, _: keep::Use) -> bool {
        false
    }

    fn table(host: &H) -> ask::Table<Self>
    where
        Self: Sized,
    {
        ask::Table::new(host)
    }

    /// returns the questions that its fibers dropped
    fn back(&mut self, host: &mut H)
    where
        Self: Sized,
    {
        use crate::ask::seat::back;
        back(self, host);
    }
}

impl<H: worker::Host> Asks<'_, H> for () {
    fn slots(_: &H, _: usize) {}

    fn clear(&mut self, _: &mut H) {}
}

impl<'d, H, U, I, const J: usize> Asks<'d, H> for [ask::Place<'d, U, I>; J]
where
    H: ask::Ports<'d, ask::Port<'d, U>, I> + desk::Lend<'d, U, I>,
    U: desk::Pool + 'd,
{
    fn slots(host: &H, from: usize) -> slots::Slot {
        const {
            type Same<'d, U> = ask::Place<'d, U>;
            assert!(J <= u16::MAX as usize);
            assert!(size_of::<ask::Place<'d, U, I>>() == size_of::<Same<'d, U>>());
            assert!(align_of::<ask::Place<'d, U, I>>() == align_of::<Same<'d, U>>());
            assert!(
                mem::offset_of!(ask::Place<'d, U, I>, 0) == mem::offset_of!(Same<'d, U>, 0)
                    && mem::offset_of!(ask::Place<'d, U, I>, 1) == mem::offset_of!(Same<'d, U>, 1)
            );
        }
        let port = host.port();
        slots::Slot {
            port: ptr::from_ref(port).cast(),
            id: port.id,
            from: from as u16,
            count: J as u16,
        }
    }

    fn clear(&mut self, host: &mut H) {
        use crate::ask::seat::clear;
        clear(self, host.desk());
    }

    fn is_out(&self, host: &mut H, used: keep::Use) -> bool {
        let is_all = used == keep::Use::Kept;
        self.iter().any(|(wait, owner)| {
            use crate::sealed::number::Number;
            (is_all || owner.0.asks.is_some_and(Number::is_kept)) && wait.is_out(host.desk())
        })
    }
}

impl<'d, H, T: 'd, I> Asks<'d, H> for keep::Plain<mutex::Place<'d, T, I>>
where
    H: ask::Ports<'d, mutex::Port<'d, T>, I> + worker::Host,
{
    fn slots(host: &H, _: usize) -> slots::Slot {
        let port = host.port();
        slots::Slot {
            port: ptr::from_ref(port).cast(),
            id: port.id,
            from: 0,
            count: 0,
        }
    }

    fn clear(&mut self, _: &mut H) {}
}

impl<'d, H: worker::Host, A: Asks<'d, H>, B: Asks<'d, H>> Asks<'d, H> for (A, B) {
    fn slots(host: &H, from: usize) -> Self::Slots {
        use crate::ask::table::slots::Pair;
        Pair(
            A::slots(host, from + mem::offset_of!(Self, 0)),
            B::slots(host, from + mem::offset_of!(Self, 1)),
        )
    }

    fn clear(&mut self, host: &mut H) {
        self.0.clear(host);
        self.1.clear(host);
    }

    fn is_out(&self, host: &mut H, used: keep::Use) -> bool {
        self.0.is_out(host, used) || self.1.is_out(host, used)
    }
}
