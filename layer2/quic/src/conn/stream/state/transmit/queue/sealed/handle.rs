use crate::conn::stream::{
    resident::slot,
    state::transmit::queue::{Map, Occupied, Side},
};

#[repr(transparent)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::conn) struct Handle(pub(in crate::conn::stream) slot::Handle<Side>);

impl Handle {
    pub(in crate::conn::stream) fn from_storage(handle: slot::Handle<Side>) -> Self {
        Self(handle)
    }

    pub(in crate::conn::stream::state::transmit) fn project<'a, 'd>(
        self,
        map: &'a mut Map<'d>,
    ) -> Occupied<'a, 'd> {
        Occupied {
            entry: map.core.retained(self.0),
            storage: &mut map.storage,
        }
    }
}
