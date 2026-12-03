use std::mem;

use dope_sys::memory;

/// Failure that still owns backend resources requiring cleanup.
pub struct Cleanup<R, P>(State<R, P>);

/// The native owner and its terminal primary occupy mutually exclusive retry phases.
enum State<R, P> {
    Owner(R),
    Primary(P),
}

impl<R: memory::Cleanup<P>, P: Copy> Cleanup<R, P> {
    pub(in crate::driver) fn new<S: Into<R>>(state: S) -> Self {
        Self(State::Owner(state.into()))
    }

    /// Retries in place; the native owner remains resident until cleanup succeeds.
    pub fn try_close<T: From<P>, E: From<R::Error>>(
        &mut self,
        mut report: impl FnMut(E),
    ) -> Result<T, E> {
        let retained = self.primary();
        match mem::replace(&mut self.0, State::Primary(retained)) {
            State::Primary(value) => Ok(T::from(value)),
            State::Owner(owner) => match owner.try_close(|error| report(E::from(error))) {
                Ok(value) => {
                    self.0 = State::Primary(value);
                    Ok(T::from(value))
                }
                Err(owner) => {
                    let error = owner.failure();
                    self.0 = State::Owner(owner);
                    Err(E::from(error))
                }
            },
        }
    }

    pub fn primary<T: From<P>>(&self) -> T {
        T::from(match &self.0 {
            State::Owner(owner) => owner.primary(),
            State::Primary(primary) => *primary,
        })
    }

    /// No pending failure remains after terminal cleanup.
    pub fn cleanup<E: From<R::Error>>(&self) -> Option<E> {
        match &self.0 {
            State::Owner(owner) => Some(E::from(owner.failure())),
            State::Primary(_) => None,
        }
    }
}
