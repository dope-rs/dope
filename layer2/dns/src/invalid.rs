use std::{error, fmt, net};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Name {
    Length(usize),
    Label { at: usize, length: usize },
    Hyphen(usize),
    Byte { at: usize, byte: u8 },
}

impl fmt::Display for Name {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Length(length) => {
                use crate::name::MOST;
                write!(f, "a name of {length} bytes, the limit is {MOST}")
            }
            Self::Label { at, length: 0 } => write!(f, "an empty part of a name at byte {at}"),
            Self::Label { at, length } => {
                use crate::name::LABEL;
                write!(
                    f,
                    "a part of a name at byte {at} of {length} bytes, the limit is {LABEL}"
                )
            }
            Self::Hyphen(at) => {
                write!(f, "a part of a name begins or ends with `-` at byte {at}")
            }
            Self::Byte { at, byte } => {
                write!(
                    f,
                    "a name cannot hold `{}` (byte {at})",
                    byte.escape_ascii()
                )
            }
        }
    }
}

impl error::Error for Name {}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Target {
    Missing,
    Port,
    Name(Name),
}

impl fmt::Display for Target {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Missing => f.write_str("there is no port, write `name:port`"),
            Self::Port => f.write_str("a port is a number from 1 to 65535"),
            Self::Name(cause) => cause.fmt(f),
        }
    }
}

impl error::Error for Target {}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Servers {
    Empty,
    Port(net::SocketAddr),
    Repeat(net::SocketAddr),
    More(net::SocketAddr),
    Address {
        line: usize,
        cause: net::AddrParseError,
    },
}

impl fmt::Display for Servers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => f.write_str("there is no name server"),
            Self::Port(server) => write!(f, "the name server {server} has no port"),
            Self::Repeat(server) => write!(f, "the name server {server} is given twice"),
            Self::More(server) => {
                use crate::servers::MOST;
                write!(f, "more than {MOST} name servers, {server} is one too many")
            }
            Self::Address { line, cause } => write!(f, "line {line}: {cause}"),
        }
    }
}

impl error::Error for Servers {}
