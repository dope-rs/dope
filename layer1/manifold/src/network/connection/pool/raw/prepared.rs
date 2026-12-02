use dope_core::{
    driver::{
        self,
        retained::flight,
        route::{Identity, table},
        storage,
    },
    io::fd::outbound::Reserved,
};

use crate::network::wire;
use dope_net::link::egress::data;

use crate::network::connection::{
    egress::reserve::demand,
    pool::{change, outbound, recv::input},
};

/// Route-branded outbound slots derived from fully allocated pool storage.
///
/// Construction is fallible; binding a route is a linear, infallible move.
pub(crate) struct Prepared<
    'w,
    'd,
    ID: Identity + 'w,
    T: dope_net::Transport,
    W: wire::Spec + 'w + 'd,
    S,
    M: input::Mode<W>,
    B: data::raw::Payload<'d>,
    K: Copy,
    const IOV: usize,
    D: demand::Mode,
    O,
    F = flight::Need<ID>,
    C = (),
> where
    'd: 'w,
{
    pub(crate) prepared: change::raw::Prepared<'w, 'd, ID, W, S, M, B, K, IOV, D, O, (), C>,
    pub(crate) flights: F,
    pub(crate) reservation: Reserved<'d, ID>,
    pub(crate) addresses: outbound::AddressTable<'d, ID, T::Prepared>,
}

impl<
    'w,
    'd,
    ID: Identity + 'w,
    T,
    W,
    S,
    M,
    B: data::raw::Payload<'d>,
    K: Copy,
    const IOV: usize,
    D,
    O,
    C,
> Prepared<'w, 'd, ID, T, W, S, M, B, K, IOV, D, O, flight::Need<ID>, C>
where
    T: dope_net::Transport,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
    D: demand::Mode,
    'd: 'w,
{
    pub(crate) fn try_reserve(
        (base, flights): change::raw::Admission<'w, 'd, ID, W, S, M, B, K, IOV, D, O, C>,
        files: table::Capacity,
        driver: &driver::Local<'d>,
    ) -> Result<Self, dope_net::Resource> {
        let slots = base.slab.capacity();
        if files.count().get() < slots.count().get() {
            return Err(dope_net::Resource::Config(
                dope_net::ConfigError::PhysicalBelowLogical {
                    logical: slots,
                    physical: files,
                },
            ));
        }
        let addrs =
            outbound::AddressTable::try_new(slots).map_err(dope_net::Resource::Allocation)?;
        let lease =
            Reserved::<ID>::try_new(driver, files).map_err(dope_net::Resource::Descriptor)?;
        Ok(Self {
            prepared: base,
            flights,
            reservation: lease,
            addresses: addrs,
        })
    }

    pub(crate) fn try_flights(
        self,
        store: storage::Context<'_, 'd>,
    ) -> Result<Admitted<'w, 'd, ID, T, W, S, M, B, K, IOV, D, O, C>, dope_net::Resource> {
        let Self {
            prepared,
            flights,
            reservation: lease,
            addresses: addrs,
        } = self;
        let flights = store
            .try_flights(flights)
            .map_err(dope_net::Resource::Allocation)?
            .slots();
        Ok(Prepared {
            prepared,
            flights,
            reservation: lease,
            addresses: addrs,
        })
    }
}

pub(crate) type Admitted<'w, 'd, ID, T, W, S, M, B, K, const IOV: usize, D, O, C = ()> =
    Prepared<'w, 'd, ID, T, W, S, M, B, K, IOV, D, O, flight::Slots<'d, ID>, C>;
