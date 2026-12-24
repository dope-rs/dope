/// the operation the played kernel took from a queue entry
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum What {
    Accept,
    Connect,
    /// receive into the caller's buffer
    Recv,
    /// receive into a page picked from a buffer group
    Pick,
    /// receive datagrams into pages from a buffer group
    Listen,
    Send,
    /// send without waiting for the peer to make room
    Now,
    /// send a batch of datagrams to one destination
    Packets,
    Write,
    Read,
    /// shut down one direction
    Shut,
    /// shut down both directions and notify outstanding operations
    End,
    Reset,
    Poll,
    Close,
    /// bound what the kernel holds of a connection
    Set,
    /// ask how much its peer has not taken
    Untaken,
}
