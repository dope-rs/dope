use dope::{socket::option, timer};

/// time limits and shares of a connection
pub trait Pace {
    /// most completions handled in one pass
    const LAND: u32 = u32::MAX;
    /// default of `worker::tcp::Listener::peers`
    const PEERS: u32 = 32 << 10;
    /// longest rest between two messages
    const IDLE: timer::Span = timer::Span::NEVER;
    /// longest time that a message may need more input without progress
    const READ: timer::Span = timer::Span::ms(10_000);
    /// longest wait for anything else, such as another service
    const WAIT: timer::Span = timer::Span::ms(30_000);
    /// longest time the peer may take for an answer, or for each `TX` bytes of a long one
    const SEND: timer::Span = timer::Span::ms(30_000);
    /// how long the peer may take to close after us; `None`: no waiting
    const SHUT: Option<timer::Span> = Some(timer::Span::ms(1_000));
    /// bytes that connections which continue may send in one pass, and as many to receive
    const SHARE: u32 = 128 << 10;
    /// further messages in one turn before other connections get theirs
    const UNITS: u32 = 16;
    /// idle time before TCP keepalive probes; `None`: no probes
    const ALIVE: Option<option::Period> = Some(option::Period::fixed::<300>());
}
