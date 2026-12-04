use crate::{Backend, sockets::Control};
use dope_sys::io::socket::msg::source;
use std::convert::Infallible;

impl source::Source for Backend {
    type Control = Control;
    type Combined = Control;

    fn compose(source: Control, _: Option<Infallible>) -> Control {
        source
    }

    fn release(control: Control) -> (Control, Option<Infallible>) {
        (control, None)
    }
}
