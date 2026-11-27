use crate::stream::send;

pub(crate) type Node<'d> = send::Buffer<'d>;

const _: () = {
    assert!(size_of::<Option<Node<'static>>>() == size_of::<Node<'static>>());
};
