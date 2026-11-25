mod cell;

pub(in crate::network::connection::oneshot) use cell::Cell;
use dope_core::{
    driver::{self, result, route::{self, Identity}},
    io::{
        event::net::{connect, send, socket::Completion},
        socket,
    },
};
use o3::depot::{self, arena::slab::external::errors};

use dope_net::link::egress::data;
use crate::network::connection::oneshot::{Pool, Progress};
use crate::network::connection::oneshot::entry::{Access, Entry};

/// Retained operations on one exact installed pool and its driver turn.
pub struct Io<'a, 'turn, 'd, ID: Identity, A: 'd, P: socket::Prepared, B: 'd>
where
    B: data::raw::StableOwner<'d>,
{
    pool: &'a mut Pool<'d, ID, A, P, B>,
    driver: &'a mut driver::Context<'turn, 'd>,
}

impl<'a, 'turn, 'd, ID: Identity, A: 'd, P: socket::Prepared, B: 'd> Io<'a, 'turn, 'd, ID, A, P, B>
where
    B: data::raw::StableOwner<'d>,
{
    /// # Safety
    /// This pool belongs to `driver`'s installed owner; retain its fixed backing,
    /// addresses and payloads until completion or quiescence, beyond this access.
    pub unsafe fn new(
        pool: &'a mut Pool<'d, ID, A, P, B>,
        driver: &'a mut driver::Context<'turn, 'd>,
    ) -> Self {
        Self { pool, driver }
    }

    pub fn socket(&mut self, done: Completion<'d>) -> Progress<A> {
        let Some(entry) = Entry::for_completion(self.pool, done.token()) else {
            done.reclaim();
            return Progress::Idle;
        };
        entry.socket(done, self.driver)
    }

    pub fn connect(
        &mut self,
        done: connect::Completion<'d>,
    ) -> Result<Progress<A>, connect::Completion<'d>> {
        let Some(entry) = Entry::for_completion(self.pool, done.token()) else {
            return Err(done);
        };
        entry.connect(done, self.driver)
    }

    pub fn send<K: route::Selection>(
        &mut self,
        done: send::Completion<'d, K>,
    ) -> Result<Progress<A>, send::Completion<'d, K>> {
        let Some(entry) = Entry::for_completion(self.pool, done.token()) else {
            return Err(done);
        };
        entry.send(done, self.driver)
    }

    /// Retries one operation; a full submission queue retains it for a later turn.
    pub fn retry_one(&mut self) -> Result<Progress<A>, result::SubmitError> {
        let Some(local) = self.pool.retries.pop_front() else {
            return Ok(Progress::Idle);
        };
        // SAFETY: this exact Pool's retry queue retained the admitted position.
        let access =
            Access::new(unsafe { depot::raw::Proof::new((&mut *self.pool, local.index())) });
        match Entry::try_new(access, local.parts().epoch()) {
            Ok(entry) => entry.retry(self.driver),
            Err(errors::Lookup::Physical { .. } | errors::Lookup::Generation { .. }) => {
                Ok(Progress::Idle)
            }
        }
    }
}
