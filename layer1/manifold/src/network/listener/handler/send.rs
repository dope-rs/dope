use std::pin;

use crate::network::listener::{conn, handler};
use dope_core::driver::{self, route::Identity};

pub(in crate::network::listener) fn notify<'w, 'd: 'w, ID: Identity, A>(
    mut app: pin::Pin<&mut A>,
    state: &mut A::Conn,
    scope: conn::Ctx<'_, 'w, 'd, ID, A::Wire, A::Egress, A::EgressTag, A::EgressMode>,
    driver: &mut driver::Local<'d>,
) where
    A: handler::Application<'w, 'd, ID>,
{
    let scope = if A::DRAIN_NOTIFY && A::is_gated(state) && A::drains(state) {
        let wake = scope.wake_target();
        match scope.try_drain() {
            Ok(done) => {
                if matches!(
                    A::send_drained(app.as_mut(), state, done),
                    handler::PostDrain::Activate
                ) {
                    wake.wake();
                }
                return;
            }
            Err(scope) => scope,
        }
    } else {
        scope
    };
    if A::NOTIFY {
        A::send(app, state, scope, driver);
    }
}
