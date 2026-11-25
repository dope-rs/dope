pub mod cases;
pub mod policies;
pub mod replies;
pub mod stores;
pub mod streams;

pub fn next<'a, 'd: 'a, F: dope_fiber::abi::Stream<'d>>(
    live: dope_fiber::context::raw::Live<'_, F>,
    mut context: std::pin::Pin<&mut dope_fiber::context::Context<'a, 'd>>,
) -> std::task::Poll<Option<F::Item>> {
    use dope_fiber::context::Continue;
    match context.as_ref().try_continue() {
        Continue::Exhausted => std::task::Poll::Pending,
        Continue::Permit(permit) => {
            let (admit, receipt) = context.as_mut().admitted(permit);
            let result = live.admitted_next(admit);
            receipt.settle(dope::core::driver::schedule::app::step::Flow::Batch);
            result
        }
    }
}
