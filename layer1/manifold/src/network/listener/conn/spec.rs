use dope_core::driver::route::Identity;
use dope_net::link::egress::data;

use crate::network::{
    conn::{egress::exec, setup::Native},
    wire,
};

pub trait Spec<'d>: Sized {
    type Id: Identity;
    type Wire: wire::Spec + 'd;
    type Body: data::raw::Payload<'d>;
    type Tag: Copy;
    type Mode: exec::Mode;
    type Native: Native<'d>;
}
