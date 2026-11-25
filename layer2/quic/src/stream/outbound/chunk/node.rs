use o3::buffer::{self, hold, segments};

use crate::stream::{outbound, release, send};

/// One send-queue node retaining contiguous storage or a segment chain.
pub(crate) enum Node<O: buffer::raw::Segment> {
    Buffer(send::Buffer<O>),
    Segments(segments::Pooled<O>),
}

impl<O: buffer::raw::Segment> Node<O> {
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Buffer(buffer) => buffer.len(),
            Self::Segments(owners) => match owners.members() {
                segments::Members::One(owner) => owner.len().get(),
                segments::Members::Many(owners) => owners.len().get(),
            },
        }
    }

    pub(in crate::stream) fn release<M: release::Mode>(
        self,
        buffers: &mut outbound::BufferCache,
    ) -> (outbound::Charge, M::Projection) {
        let (resident_bytes, segments, proof) = match self {
            Self::Buffer(buffer) => {
                let len = buffer.len();
                let resident = buffer.resident();
                let proof = M::project(|| hold::Charge::from_owner(len, resident));
                buffer.recycle_into(buffers);
                (resident, usize::from(len != 0), proof)
            }
            Self::Segments(owners) => {
                let (resident, count) = match owners.members() {
                    segments::Members::One(owner) => (buffer::Residency::resident(owner), 1),
                    segments::Members::Many(owners) => (
                        buffer::Residency::resident(owners.as_chain()),
                        owners.as_chain().count().into_raw() as usize,
                    ),
                };
                (resident, count, M::project(|| hold::Charge::from(owners)))
            }
        };
        (
            outbound::Charge {
                resident_bytes,
                segments,
                ..outbound::Charge::default()
            },
            proof,
        )
    }
}

const _: () = {
    use o3::buffer::{resident, storage};
    assert!(size_of::<Node<storage::Shared>>() == 4 * size_of::<usize>());
    assert!(size_of::<Option<Node<storage::Shared>>>() == size_of::<Node<storage::Shared>>());
    assert!(
        size_of::<Option<Node<resident::Shared<'static>>>>()
            == size_of::<Node<resident::Shared<'static>>>()
    );
};
