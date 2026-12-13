use crate::runtime::routing::CONNECTION_ID_LEN;
use crate::{security::relay::Ticket, wire::packet};
use dope_sys::io::socket::route::selector::{Bootstrap, PrefixPlan, Selector};
use std::net;

pub trait Sealed {}

impl Sealed for net::SocketAddr {}

const SHORT_KEY_OFFSET: u8 = 1;
const LONG_LENGTH_OFFSET: u8 = 5;
const LONG_KEY_OFFSET: u8 = 6;
const SHORT_MINIMUM_LEN: u8 = SHORT_KEY_OFFSET + CONNECTION_ID_LEN as u8;
const LONG_MINIMUM_LEN: u8 = LONG_KEY_OFFSET + CONNECTION_ID_LEN as u8 + 1;

pub(super) const SELECTOR: Selector = Selector::fixed::<
    0,
    { packet::FORM_LONG },
    SHORT_KEY_OFFSET,
    SHORT_MINIMUM_LEN,
    LONG_LENGTH_OFFSET,
    { CONNECTION_ID_LEN as u8 },
    LONG_KEY_OFFSET,
    LONG_MINIMUM_LEN,
>();

pub(super) const BOOTSTRAP: Bootstrap = Bootstrap::fixed::<
    1,
    { packet::QUIC_V1 },
    0xe0,
    { packet::FORM_LONG | packet::FIXED_BIT },
    8,
    { packet::MAX_CONNECTION_ID_LEN as u8 },
>();

pub(super) const PREFIX: PrefixPlan = PrefixPlan::fixed::<
    { Ticket::LEN as u8 },
    { packet::FORM_LONG | packet::FIXED_BIT },
    { Ticket::MARKERS[0] },
    { Ticket::MARKERS[1] },
>();

const _: () = assert!(Ticket::LEN <= u8::MAX as usize);
