use dope_core::driver::route::Identity;
use o3::base::Either;
use o3::base::cell::region;

use crate::client::port::error;
use crate::client::{conn, port};
use crate::network::connection::egress;
use crate::network::connection::identity::Identity as _;
use dope_net::link::egress::data;

impl<'d, L: data::raw::Payload<'d>, R: data::raw::Payload<'d>, ID: Identity>
    port::Port<'d, Either<L, R>, ID>
{
    pub fn try_left(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        conn: conn::Id<'d, ID>,
        load: egress::NonEmpty<L>,
    ) -> Result<(), error::Unsent<'d, L, ID>> {
        let Some(slot) = self
            .arena
            .get(dope_net::link::egress::lane::Lane::from_slot(conn.slot()))
        else {
            return Err(error::Unsent::Unknown {
                connection: conn,
                load,
            });
        };
        let entry = slot.state();
        let Some(proof) = entry.writable(conn) else {
            return Err(error::Unsent::Inactive {
                connection: conn,
                load,
            });
        };
        let queue = slot.queue();
        let geometry = load.geometry();
        let index = match queue.try_one(token, geometry) {
            Ok(index) => index,
            Err(cause) => {
                return Err(error::Unsent::Capacity {
                    connection: conn,
                    failure: egress::reserve::error::Capacity { load, cause },
                });
            }
        };
        queue.commit(
            token,
            index,
            Either::Left(load.into_inner()),
            geometry,
            dope_net::link::egress::Resident::ZERO,
        );
        entry.mark_ready(proof);
        Ok(())
    }

    pub fn try_right(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        conn: conn::Id<'d, ID>,
        load: egress::NonEmpty<R>,
    ) -> Result<(), error::Unsent<'d, R, ID>> {
        let Some(slot) = self
            .arena
            .get(dope_net::link::egress::lane::Lane::from_slot(conn.slot()))
        else {
            return Err(error::Unsent::Unknown {
                connection: conn,
                load,
            });
        };
        let entry = slot.state();
        let Some(proof) = entry.writable(conn) else {
            return Err(error::Unsent::Inactive {
                connection: conn,
                load,
            });
        };
        let queue = slot.queue();
        let geometry = load.geometry();
        let index = match queue.try_one(token, geometry) {
            Ok(index) => index,
            Err(cause) => {
                return Err(error::Unsent::Capacity {
                    connection: conn,
                    failure: egress::reserve::error::Capacity { load, cause },
                });
            }
        };
        queue.commit(
            token,
            index,
            Either::Right(load.into_inner()),
            geometry,
            dope_net::link::egress::Resident::ZERO,
        );
        entry.mark_ready(proof);
        Ok(())
    }
}
