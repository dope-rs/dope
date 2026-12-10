use crate::network::{listener::native, wire};
use dope_core::driver::settings;

use crate::{app::env::quota, timing};

pub trait Spec {
    type Transport: dope_net::Transport;
    type Wire: wire::Spec;
    type Native: native::Policy;
    type Driver: settings::Profile;
    type Timing: timing::Policy;
    type Admission: quota::Policy;
}
