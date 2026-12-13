use dope_sys::table::permit;
use o3::{alloc, base::num::Step, depot, depot::queue::resident::fifo};

mod support;
pub(crate) use support::Support;

#[repr(transparent)]
pub struct Fifo<G: Step, I: depot::raw::Compact>(fifo::Grants<G, I>);

impl<G: Step, I: depot::raw::Compact> permit::Queue for Fifo<G, I> {
    type Generation = G;
    type Index = I;
    type Capability = Support;

    fn try_acquire() -> Result<Self::Capability, permit::Absent> {
        Ok(Support::Available)
    }

    fn arm(
        &self,
        &Support::Available: &Self::Capability,
        index: I,
        epoch: G,
    ) -> Result<(), fifo::State> {
        self.0.arm(index, epoch)
    }

    fn cancel(&self, &Support::Available: &Self::Capability, index: I, epoch: G) -> fifo::State {
        self.0.cancel(index, epoch)
    }

    fn take(&self, &Support::Available: &Self::Capability, index: I, epoch: G) -> fifo::State {
        self.0.take(index, epoch)
    }

    fn grant_one(&self, &Support::Available: &Self::Capability) -> Option<(I, G)> {
        self.0.grant_one()
    }
}

impl<G: Step, I: depot::raw::Compact> permit::Create for Fifo<G, I> {
    fn try_new(capacity: usize) -> Result<Self, alloc::Error> {
        const {
            let align = align_of::<usize>();
            assert!(
                size_of::<Self>()
                    == (3 * size_of::<u32>()).next_multiple_of(align) + size_of::<usize>()
            );
            assert!(align_of::<Self>() == align);
        }
        fifo::Grants::try_new(capacity).map(Self)
    }
}
