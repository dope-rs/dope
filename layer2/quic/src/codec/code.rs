/// transport error codes (RFC 9000, 20.1; the last from RFC 9368)
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u16)]
pub enum Code {
    No = 0,
    Internal = 1,
    Refused = 2,
    Flow = 3,
    Streams = 4,
    State = 5,
    Size = 6,
    Frame = 7,
    Params = 8,
    Ids = 9,
    Protocol = 0xa,
    Token = 0xb,
    App = 0xc,
    Crypto = 0xd,
    Keys = 0xe,
    Aead = 0xf,
    Path = 0x10,
    Version = 0x11,
}
