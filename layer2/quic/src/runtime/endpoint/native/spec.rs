use crate::{
    conn::id,
    runtime::{
        endpoint::{Bundle, Transport, native::Sealed, owner},
        mux::handler,
    },
    stream,
};

pub trait Spec<'d, const ID: u8>: Sealed {
    type Handler: handler::Handler<'d, ID, Self::Buffer, id::Driver<'d>>;
    type App;
    type Binding: owner::Binding<'d, ID>;
    type Link: Transport<'d, ID, Buffer = Self::Buffer>;
    type Buffer: stream::Recv;
}

impl<'d, const ID: u8, H, A, M, T> Spec<'d, ID> for Bundle<H, A, M, T>
where
    T: Transport<'d, ID>,
    H: handler::Handler<'d, ID, T::Buffer, id::Driver<'d>>,
    M: owner::Binding<'d, ID>,
{
    type Handler = H;
    type App = A;
    type Binding = M;
    type Link = T;
    type Buffer = T::Buffer;
}
