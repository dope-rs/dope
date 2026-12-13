use crate::network::listener::sealed::{Permits, arena::Headers};

use crate::network::{
    conn::{
        egress::{exec, reserve::demand},
        setup::Native,
    },
    listener::{
        self, conn,
        writer::{memory::geometry::Geometry, state},
    },
};
use dope_core::driver::{
    self,
    route::{Identity, table},
    schedule::ready,
};
use dope_net::link::egress::data;
use o3::{
    alloc,
    base::{Either, cell::region},
    depot::{
        arena::{pool::recycle, slab::sibling},
        capacity,
        queue::resident::fifo,
    },
};

type Prepared<M, T, I> = Result<(T, demand::Setup<listener::Reserve<M>>, I), alloc::Error>;

pub(in crate::network::listener) struct Backing<'d, ID: Identity, B, K> {
    pub(in crate::network::listener) direct: super::Direct<'d, ID, B, K>,
    pub(in crate::network::listener) headers: Headers<'d, ID>,
    pub(in crate::network::listener) columns: super::Columns<'d, ID, B, K>,
}

fn permits<'d, T>(
    driver: &driver::Local<'d>,
    lanes: table::Capacity,
) -> Result<Permits<'d, T>, alloc::Error> {
    let grants = fifo::Grants::<ready::Retained<'d>, u32, T>::try_new(lanes.count().get())?;
    Ok(sibling::Permits::new(driver.regions().1.bind(grants)))
}

impl<'d, ID: Identity, B: data::Payload<'d>, K: Copy> Backing<'d, ID, B, K> {
    pub(in crate::network::listener) fn try_new<M: exec::Mode, N: Native<'d>>(
        shape: Geometry<M>,
        lanes: table::Capacity,
        driver: &driver::Local<'d>,
        seed: region::Seed<'d, listener::Path<ID>>,
    ) -> Prepared<
        M,
        Self,
        impl Iterator<Item = conn::Control<'d, ID, B, K>> + use<'d, ID, B, K, M, N>,
    > {
        let (setup, direct, headers) = shape.into_parts();
        let (seed, header) = seed.split();
        let (direct, homes, tickets) = match direct {
            None => (recycle::Storage::absent(seed), None, None),
            Some(count) => {
                let count = capacity::Count::new(count.get());
                if count != lanes.count() {
                    (recycle::Storage::try_new(count, seed)?, None, None)
                } else if N::RECYCLED {
                    let (stock, tickets) = recycle::Storage::try_full(count, seed)?;
                    (stock, None, Some(tickets))
                } else {
                    let (stock, homes) = recycle::Storage::try_fixed(count, seed)?;
                    (stock, Some(homes), None)
                }
            }
        };
        let store = Headers::try_new(headers, header)?;
        let pooled = match direct {
            recycle::Storage::Pooled(_) => Some(permits(driver, lanes)?),
            _ => None,
        };
        let columns = (
            pooled,
            if headers.is_some() {
                Some(permits(driver, lanes)?)
            } else {
                None
            },
        );
        let slots = homes.into_iter().flatten().map(Either::Right);
        let controls = slots
            .chain(tickets.into_iter().flatten().map(Either::Left))
            .map(|home| conn::Control {
                send: state::Send::new(Some(home)),
                failure: None,
            });
        Ok((
            Self {
                direct,
                headers: store,
                columns,
            },
            setup,
            controls,
        ))
    }
}
