use dope_sys::{
    kernel,
    ring::{self, soft},
};
use std::cell;

thread_local! {
    pub(super) static KEPT: cell::RefCell<Kept> = const { cell::RefCell::new(Kept {
        rings: Vec::new(),
        tables: Vec::new(),
    }) };
}

pub(super) struct Kept {
    pub(super) rings: Vec<soft::Rows>,
    pub(super) tables: Vec<soft::Reader>,
}

pub(super) fn rows(plan: &ring::Plan) -> Result<(soft::Rows, ring::raw::Queues), kernel::Error> {
    let kept = KEPT.with_borrow_mut(|kept| kept.rings.extract_if(.., |one| one.fits(plan)).next());
    match kept {
        Some(rows) => rows.again(plan),
        None => soft::Rows::open(plan),
    }
}
