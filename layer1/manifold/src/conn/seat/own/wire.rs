use crate::{
    conn::{self, seat::own},
    worker,
};

/// the buffers that a row owns
pub struct Wire<'d, F> {
    pub(crate) rx: own::Rx<'d, F>,
    pub(crate) tx: own::Tx<'d, F>,
    pub(crate) need: bool,
}

const _: () = assert!(size_of::<Wire<'_, conn::At<worker::Zero>>>() == 40);
