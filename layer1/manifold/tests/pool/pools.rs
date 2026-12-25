use dope::timer;
use dope_manifold::desk;

/// a pool with bytes as questions and replies; `UP` is never 0, since the tests write notes
pub(super) trait Bytes:
    desk::Pool<Query = u8, Reply = u8, Fault = desk::Miss, Pin = u8, Own = ()>
{
}

impl<U: desk::Pool<Query = u8, Reply = u8, Fault = desk::Miss, Pin = u8, Own = ()>> Bytes for U {}

const RETRY: desk::Retry = desk::Retry::new(timer::Span::ms(200), timer::Span::ms(5000));

/// a question that every lane refuses
pub(super) const BAD: u8 = 200;

/// a question whose lane allows an answer of three bytes
pub(super) const FEW: u8 = 201;

/// four orders on a lane, answers up to 40 bytes, 20 for query 20
pub(super) enum Users {}

impl desk::Pool for Users {
    type Query = u8;
    type Reply = u8;
    type Fault = desk::Miss;
    type Pin = u8;
    type Own = ();
    const DEPTH: usize = 4;
    const ENDLESS: bool = false;
    const MOST: u32 = 40;
    const UP: usize = 16;
    const RETRY: desk::Retry = RETRY;
    const WARM: bool = false;

    fn most(query: &u8) -> u32 {
        if *query == 20 { 20 } else { Self::MOST }
    }
}

/// one order at a time, on warm lanes, to peers that serve alike
pub(super) enum Posts {}

impl desk::Pool for Posts {
    type Query = u8;
    type Reply = u8;
    type Fault = desk::Miss;
    type Pin = u8;
    type Own = ();
    const DEPTH: usize = 1;
    const ENDLESS: bool = false;
    const MOST: u32 = 8;
    const UP: usize = 16;
    const RETRY: desk::Retry = RETRY;
    const WARM: bool = true;
    const SPREAD: bool = true;
}

/// one endless order, without credit
pub(super) enum Events {}

impl desk::Pool for Events {
    type Query = u8;
    type Reply = u8;
    type Fault = desk::Miss;
    type Pin = u8;
    type Own = ();
    const DEPTH: usize = 1;
    const ENDLESS: bool = true;
    const MOST: u32 = 0;
    const UP: usize = 16;
    const RETRY: desk::Retry = RETRY;
    const WARM: bool = false;
}

/// as few lanes as possible, the last one used goes first
pub(super) enum Lean {}

impl desk::Pool for Lean {
    type Query = u8;
    type Reply = u8;
    type Fault = desk::Miss;
    type Pin = u8;
    type Own = ();
    const DEPTH: usize = 2;
    const ENDLESS: bool = false;
    const MOST: u32 = 8;
    const UP: usize = 16;
    const RETRY: desk::Retry = RETRY;
    const WARM: bool = false;
    const LEAN: bool = true;
}
