use dope_core::{
    driver,
    io::{
        fd::handles,
        socket::{self, install::Install, option},
    },
};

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

impl crate::Listen for Unix {
    type ListenerConfig = ();
    type BoundListener = socket::Listener<socket::Unix>;

    fn bind<'d>(
        driver: &mut driver::Local<'d>,
        addr: &socket::Unix,
        cap: socket::Backlog,
        config: &(),
        options: &mut option::Set,
    ) -> Result<(handles::Descriptor<'d>, socket::Unix), crate::BindingError> {
        Install::bind_stream(&mut *driver, addr, cap, config, options)
            .map_err(crate::BindingError::Bootstrap)
    }

    fn adopt<'d>(
        driver: &mut driver::Local<'d>,
        bound: socket::Listener<socket::Unix>,
    ) -> Result<(handles::Descriptor<'d>, socket::Unix), crate::BindingError> {
        Install::adopt_bound(&mut *driver, bound).map_err(crate::BindingError::Bootstrap)
    }
}
