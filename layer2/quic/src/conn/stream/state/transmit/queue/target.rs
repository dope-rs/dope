use crate::conn::stream::{
    Error, resident,
    state::{
        resident::{sides, table::Table},
        transmit::queue,
    },
};
use crate::stream::send::admit;
use crate::wire::{stream::Id, varint::VarInt};

pub(in crate::conn) trait Target: Copy + Into<Id> {
    type Error: From<Error>;

    fn terminal(self, core: &mut queue::Core, table: &Table, local: bool) -> Option<admit::Cause>;
    fn bind<'a>(
        self,
        core: &'a mut queue::Core,
        table: &mut Table,
        credit: VarInt,
        mode: queue::Preparation,
    ) -> Result<Option<queue::Slot<'a>>, Self::Error>;
}

impl Target for Id {
    type Error = Error;

    fn terminal(self, core: &mut queue::Core, table: &Table, local: bool) -> Option<admit::Cause> {
        terminal(core, table.find::<true>(self).map(|(_, slot)| slot), local)
    }

    fn bind<'a>(
        self,
        core: &'a mut queue::Core,
        table: &mut Table,
        credit: VarInt,
        mode: queue::Preparation,
    ) -> Result<Option<queue::Slot<'a>>, Error> {
        Ok(queue::prepare(core, self, None, credit, mode, table)?.map(|(_, entry)| entry))
    }
}

impl Target for resident::Local {
    type Error = resident::Error;

    fn terminal(self, core: &mut queue::Core, table: &Table, local: bool) -> Option<admit::Cause> {
        terminal(core, table.try_slot::<true>(self).ok()?, local)
    }

    fn bind<'a>(
        self,
        core: &'a mut queue::Core,
        table: &mut Table,
        credit: VarInt,
        mode: queue::Preparation,
    ) -> Result<Option<queue::Slot<'a>>, resident::Error> {
        let side = sides::State::<true>::new(table)
            .try_exact(self)
            .map_err(resident::Error::Stale)?;
        Ok(queue::bind::<true>(core, side, self.id(), credit, mode)?.map(|(_, entry)| entry))
    }
}

fn terminal(core: &mut queue::Core, slot: Option<u32>, local: bool) -> Option<admit::Cause> {
    match slot {
        Some(slot) => core.bind_at(slot)?.get_mut().open().err(),
        None => local.then_some(admit::Cause::Retired),
    }
}
