use dope_core::io::socket::{self, option};

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct StreamConfig {
    pub recv_buffer_size: Option<option::Buffer>,
    pub send_buffer_size: Option<option::Buffer>,
}

pub struct Unix;

impl crate::Transport for Unix {
    type Addr = socket::Unix;
    type Prepared = socket::Unix;
    type StreamConfig = StreamConfig;

    fn options(config: StreamConfig) -> option::Set {
        option::Set::new(
            config.recv_buffer_size,
            config.send_buffer_size,
            None,
            None,
            None,
            None,
            None,
        )
    }
}

impl crate::Builtin for Unix {
    type Policy = ();
    type Native<'a> = &'a Self::Prepared;
}
