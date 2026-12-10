use crate::{
    engine::register,
    io::reactor::{
        complete::{Capture, flags::Flow},
        event::fault::Echo,
        read,
        ready::{Key, Slots, store::Layout},
    },
    table::change,
};

/// Host completion representation retained by a readiness backend owner.
pub trait Driver: Layout<Reader: read::Context<Flow = Flow>> {
    type Observation: Copy
        + Eq
        + Capture<Echo<Key<Self>>, <Slots<Self> as change::raw::Slots>::Physical, Flow>;

    fn shutdown(interest: register::Interest) -> <Slots<Self> as change::raw::Slots>::Data;
}
