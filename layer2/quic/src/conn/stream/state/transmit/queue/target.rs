use crate::conn::stream::{
    Error, Row, resident,
    state::{
        resident::{sides::Claim, table::Table},
        transmit::queue,
    },
};
use crate::stream::send::admit;
use crate::wire::stream::Id;

pub(in crate::conn) trait Target: Copy + Into<Id> {
    const EXACT: bool;
    type Error: From<Error>;
    type Registry<'a>: Claim<'a>;

    fn select(self, table: &mut Table) -> Result<Self::Registry<'_>, Self::Error>;
    fn terminal(
        self,
        core: &queue::Core,
        registry: Self::Registry<'_>,
        local: bool,
    ) -> Option<admit::Cause>;
}

impl Target for Id {
    const EXACT: bool = false;
    type Error = Error;
    type Registry<'a> = &'a mut Table;

    fn select(self, table: &mut Table) -> Result<Self::Registry<'_>, Error> {
        Ok(table)
    }

    fn terminal(self, core: &queue::Core, table: &mut Table, local: bool) -> Option<admit::Cause> {
        terminal(core, table.find::<true>(self).map(|row| row.1), local)
    }
}

impl Target for resident::Local {
    const EXACT: bool = true;
    type Error = resident::Error;
    type Registry<'a> = Row<'a>;

    fn select(self, table: &mut Table) -> Result<Row<'_>, resident::Error> {
        table.exact(self).map_err(resident::Error::Stale)
    }

    fn terminal(self, core: &queue::Core, row: Row<'_>, local: bool) -> Option<admit::Cause> {
        terminal(core, row.get().slot::<true>(), local)
    }
}

fn terminal(core: &queue::Core, slot: Option<u32>, local: bool) -> Option<admit::Cause> {
    match slot {
        Some(slot) => core.current(slot)?.value().open().err(),
        None => local.then_some(admit::Cause::Retired),
    }
}
