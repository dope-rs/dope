use crate::conn::seat;
use dope::queue;

/// why a row gets a turn
pub enum Why<'d, N, P> {
    Came(queue::Came<'d, seat::Lent<N, P>>),
    Rung,
    Late,
}
