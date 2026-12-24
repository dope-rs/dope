use crate::keep;
use dope_sys::socket::addr;

mod cause;
mod frame;
mod input;
mod joined;
pub mod layer;
mod out;
mod pace;
mod pass;
mod pause;
mod protocol;
mod seen;
mod step;
pub(crate) mod tcp;
mod text;
mod tide;
mod units;

pub use cause::Cause;
pub use frame::Frame;
pub use input::Input;
pub use joined::Joined;
pub use out::{Out, aside::Aside, gone::Gone};
pub use pace::Pace;
pub use pass::Pass;
pub use pause::Pause;
pub use protocol::Protocol;
pub use seen::Seen;
pub use step::Step;
pub use text::{Text, lent::Lent};
pub use tide::Tide;
pub use units::Units;

/// every default of `Pace`
pub enum Public {}

impl Pace for Public {}

/// where a connection came from, and what TLS agreed on
#[derive(Clone, Copy)]
pub struct Origin<'a> {
    pub door: u8,
    pub peer: Option<addr::Internet>,
    pub alpn: Option<&'a [u8]>,
    pub leaf: Option<&'a [u8]>,
}

/// the wire of one visit, lent to each of its messages
pub struct Io<'w, 'd, O> {
    pub seen: Seen<'w, 'd>,
    pub units: &'w mut Units,
    pub input: Input<'w>,
    pub out: O,
}

/// what a protocol gets for one turn
///
/// ```compile_fail,E0382
/// use dope_manifold::io::{Out, Pause, Protocol, Turn};
///
/// fn twice<'w, 'd, P: Protocol<'d>, O: Out<'w, P::Load>>(
///     protocol: &mut P,
///     turn: Turn<'_, 'w, 'd, P, O>,
/// ) -> Result<Pause, P::Error> {
///     let _ = protocol.turn(turn)?;
///     protocol.turn(turn)
/// }
/// ```
pub struct Turn<'t, 'w, 'd, P: Protocol<'d>, O> {
    pub hold: &'t mut P::Hold,
    pub work: keep::Work<'t, P::Work>,
    pub host: &'t mut P::Host,
    pub io: &'t mut Io<'w, 'd, O>,
}
