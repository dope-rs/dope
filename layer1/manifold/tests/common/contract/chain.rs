use {
    dope_manifold::network::conn::egress::metadata::arena::{Arena, CreateError, Store},
    dope_net::link::egress::{Admission, Config, Credit, Entries, lane::Lane},
    o3::{
        base::cell::region,
        buffer::{pool, write::consume},
    },
    std::num::NonZero,
};

pub static A: &[u8] = b"a";
pub static B: &[u8] = b"bb";
pub static C: &[u8] = b"ccc";
pub static D: &[u8] = b"dddd";
pub static REJECTED: &[u8] = b"rejected";
pub const LANE: Lane = Lane::at(NonZero::<u32>::MIN);

#[derive(Debug)]
pub enum Error {
    Empty,
    Extend(consume::Error),
}

pub trait SingleLane {
    fn try_shared<'d, T>(
        self,
        token: &region::Token<region::Identity<'d>>,
    ) -> Result<Arena<'d, T>, CreateError>;

    fn full(self) -> Admission;
}

impl SingleLane for Credit {
    fn try_shared<'d, T>(
        self,
        token: &region::Token<region::Identity<'d>>,
    ) -> Result<Arena<'d, T>, CreateError> {
        let store = Store::try_new(Config::shared(self), NonZero::<usize>::MIN)?;
        Arena::try_new(token, store).map_err(CreateError::Allocation)
    }

    fn full(self) -> Admission {
        Admission::Storage {
            lane: LANE,
            requested: self,
            available: Entries::new(0),
        }
    }
}

pub trait Fill {
    fn try_cursor(&self, bytes: &[u8]) -> Result<pool::Cursor, Error>;
}

impl Fill for pool::Pool {
    fn try_cursor(&self, bytes: &[u8]) -> Result<pool::Cursor, Error> {
        let mut value = self.cursor().ok_or(Error::Empty)?;
        value.try_append(bytes).map_err(Error::Extend)?.commit();
        Ok(value)
    }
}
