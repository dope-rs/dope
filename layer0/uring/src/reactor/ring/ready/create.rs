use crate::reactor::register::owned;
use dope_sys::{
    memory,
    memory::buffer::provided::Producer as _,
    ring::{Access as _, Owner as _},
};

use crate::reactor::ring::{
    Ready,
    ready::{Error, Failure, GROUP, Ring, buffers, complete, ready},
};

impl<T: complete::raw::Token, L: memory::raw::Receive> ready::raw::Create for Ready<T, L> {
    unsafe fn new(
        ring: Ring<T>,
        context: &buffers::raw::Context<L>,
    ) -> Result<Self, Failure<T, L>> {
        let producer = match buffers::raw::Producer::new(context) {
            Ok(producer) => producer,
            Err(error) => return Err(Error::Open { ring, error }),
        };
        let mut ring = match ring.try_register() {
            Ok(ring) => ring,
            Err(error) => {
                return Err(Error::Registration { error, producer });
            }
        };
        let error = match ring.registry().buffer(&mut producer.registration(GROUP)) {
            Ok(()) => {
                return Ok(Self {
                    owner: owned::Buffered {
                        owner: ring,
                        storage: producer,
                    },
                });
            }
            Err(error) => error,
        };
        Err(Error::Provided {
            error,
            ring,
            producer,
        })
    }
}
