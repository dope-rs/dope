use crate::{app, codec};

pub(in crate::endpoint) enum Fault<E> {
    Wire(codec::Code, u8),
    App(E),
    Told(Box<app::Closed<E>>),
}

impl<E> From<codec::Code> for Fault<E> {
    fn from(code: codec::Code) -> Self {
        Self::Wire(code, 0)
    }
}

impl<E> From<crate::Error> for Fault<E> {
    fn from(error: crate::Error) -> Self {
        match error {
            crate::Error::Wire(code, kind) => Self::Wire(code, kind),
            crate::Error::Tls(..) => app::Closed::Broken(error).into(),
        }
    }
}

impl<E> From<app::Closed<E>> for Fault<E> {
    fn from(how: app::Closed<E>) -> Self {
        Self::Told(Box::new(how))
    }
}

impl<E> From<Fault<E>> for app::Closed<E> {
    fn from(fault: Fault<E>) -> Self {
        match fault {
            Fault::Wire(code, kind) => Self::Broken(crate::Error::Wire(code, kind)),
            Fault::App(error) => Self::App(error),
            Fault::Told(how) => *how,
        }
    }
}
