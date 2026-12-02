pub mod competing;
pub mod redial;
pub mod yielding;

#[derive(Debug)]
pub enum Error {
    Received,
    Bytes(Vec<u8>),
    PrepareConnections(u32),
    CloseConnections(u32),
    QuiesceShutdown { quiesced: u32, retired: u32 },
    Flush { pending: bool, empty: bool },
    Closed { conns: u32, closed: u32 },
}
