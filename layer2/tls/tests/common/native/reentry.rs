use rustls::ServerConnection;
use std::{
    cell::{BorrowError, Cell, RefCell},
    num::NonZero,
    sync::Arc,
};

use dope::core::driver::route::KeyTag;
use dope::manifold::network::wire::domain::{Bootstrap as _, Limits};
use dope::net::Resource;
use dope_test::alloc::Observe;
use dope_tls::tls::{
    Tls,
    endpoint::{self, layout::Staged},
};

pub struct Context {
    pub sessions: endpoint::Sessions<ServerConnection>,
    pub config: Arc<rustls::ServerConfig>,
}

thread_local! {
    pub static CONTEXT: RefCell<Option<Context>> = const { RefCell::new(None) };
    static ARMED: Cell<State> = const { Cell::new(State::Idle) };
}

#[derive(Debug)]
pub enum Error {
    Borrow(BorrowError),
    Missing,
    Binding(Resource),
}

enum State {
    Idle,
    After(usize),
    Complete(Result<(), Error>),
}

pub struct Reentrant;

impl Reentrant {
    pub fn on_alloc<T>(after: usize, run: impl FnOnce() -> T) -> (T, Option<Result<(), Error>>) {
        let previous = ARMED.replace(State::After(after));
        let value = run();
        let result = match ARMED.replace(previous) {
            State::Complete(result) => Some(result),
            State::Idle | State::After(_) => None,
        };
        (value, result)
    }
}

impl Observe for Reentrant {
    type Events = ();

    extern "C" fn can_allocate(_: usize, _: usize, _: Option<NonZero<usize>>) -> bool {
        let state = match ARMED.replace(State::Idle) {
            State::After(0) => State::Complete(CONTEXT.with(|owner| {
                let owner = owner.try_borrow().map_err(Error::Borrow)?;
                let owner = owner.as_ref().ok_or(Error::Missing)?;
                Tls::<ServerConnection>::try_runtime::<KeyTag<0>>(
                    Limits::fixed::<1, 0, 0, { 64 * 1024 }>(),
                    endpoint::Config::from(owner.config.clone())
                        .with_staged(Staged::fixed::<0>())
                        .bind(&owner.sessions),
                )
                .map(drop)
                .map_err(Error::Binding)
            })),
            State::After(after) => State::After(after - 1),
            state => state,
        };
        ARMED.set(state);
        true
    }
}
