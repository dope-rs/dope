use dope_core::driver::{route::Identity, schedule};
use std::pin::Pin;

use crate::network::datagram::{
    group::{Handler, State},
    send,
};

mod app;

fn retire<'d, ID: Identity>(
    mut sockets: Pin<&mut State<'d, ID>>,
    handler: &mut impl Handler<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
) {
    while let Some((_, outcome, payload)) = sockets.as_mut().sender_mut().retire(turn.maint()) {
        drop(payload);
        if matches!(outcome, send::Outcome::Submit(_)) {
            handler.sent(outcome);
        }
    }
}
