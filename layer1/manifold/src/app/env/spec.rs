use crate::network::wire;
use dope_core::driver::settings;

use crate::{app::env::quota, timing};

pub trait Spec {
    type Transport: dope_net::Transport;
    type Wire: wire::Spec;
    type Driver: settings::Profile;
    type Timing: timing::Policy;
    type Admission: quota::Policy;
}
