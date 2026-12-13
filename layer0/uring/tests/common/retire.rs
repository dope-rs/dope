use dope::core::{
    driver::route::{KeyTag, Operation},
    executor,
    io::event::{Dispatch, Selected},
};
use dope_sys::io::reactor::event::kind;
use dope_test::harness::signals::LocalGateRef;
use std::{marker::PhantomData, ops::ControlFlow, pin::Pin};

#[derive(Debug)]
pub struct Payload<'a>(pub [u8; 8], pub &'a mut usize);

impl AsMut<[u8]> for Payload<'_> {
    fn as_mut(&mut self) -> &mut [u8] {
        &mut self.0
    }
}

impl Drop for Payload<'_> {
    fn drop(&mut self) {
        *self.1 += 1;
    }
}

pub struct Receive<'a, 'd>(
    pub LocalGateRef<'a>,
    pub Operation<'d, KeyTag<1>, kind::Recv>,
);

impl<'d> executor::Observer<'d> for Receive<'_, 'd> {
    type Scope = PhantomData<KeyTag<1>>;

    fn receive<'event>(
        this: Pin<&Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        match event.select() {
            Selected::RecvData(member) => {
                assert!(this.1.matches(member.get().token()));
                let (done, _) = member.take();
                assert_eq!(done.into_batch().2.as_ref(), b"typed");
                this.0.hit();
                ControlFlow::Continue(())
            }
            other => ControlFlow::Break(other.dispatch()),
        }
    }
}
