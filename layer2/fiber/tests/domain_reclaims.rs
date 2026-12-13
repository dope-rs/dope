use dope_core::driver::{
    schedule::{
        app::PollResult::Polled,
        ready::{Readiness, node},
    },
    settings,
};
use dope_test::{
    harness::Executor,
    setup::{
        profile,
        support::{Configure as _, Targets as _},
    },
};

#[test]
fn domain_reclaims() {
    use core::{pin::pin, task::Poll};
    use dope_core::driver::schedule::ready::node::{
        binding::{Bank, Binding as _},
        pool::Pool,
        topology::Endpoint,
    };
    use dope_fiber::task::{PollFn, Ready, Task, batch, context::Context};

    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>()
        .with_ready(3)
        .expect("ready capacity");
    Executor((), config)
        .try_clean::<()>(|core, (), _| {
            let (_, context, control) = core.split();
            let work = control.begin().turn().app();
            let driver = context.context();
            let dref = driver.driver_ref();
            let slot = dref.ready().make_slot(dref.target()).expect("root");
            let target = slot.target();
            let parent = node::Parent::from(target);
            let mut cx = Context::new(target, work, driver);
            let mut pool = batch::Pool::<1>::try_new(target.into()).expect("one task credit");
            let mut wake = None;
            {
                let child = PollFn::new(|cx| {
                    let waker = cx.completion();
                    waker.wake();
                    wake = Some(waker);
                    Poll::<()>::Pending
                });
                let mut pending = pin!(Task::new(batch::Join::from_array(&mut pool, [child])));
                assert!(matches!(
                    cx.try_poll(pending.as_mut()),
                    Polled(Poll::Pending)
                ));
                assert!(slot.take() == Readiness::Ready);
            }
            wake.expect("cancelled wake").wake();
            assert!(slot.take() == Readiness::Idle);
            assert!(matches!(
                parent.try_admit(),
                Err(node::Error::Capacity { available: 0, .. })
            ));
            {
                let join = batch::Join::from_array(&mut pool, [Ready::new(7)]);
                let Polled(Poll::Ready(Ok(outputs))) = cx.try_poll(pin!(Task::new(join))) else {
                    panic!("reclaimed credit");
                };
                assert!(outputs.eq([7]));
            }
            drop(pool);
            assert!(parent.try_admit().is_ok());

            let (pool, root) = Pool::<1>::try_rooted(parent).expect("node pool");
            let ready = Endpoint::try_new(parent).expect("owner");
            let mut owner = pin!(Bank::new(pool, ready).with_slots([()]));
            let (bank, mut slots) = owner.as_mut().split();
            let (pool, _) = bank.parts();
            drop(slots.fresh().expect("first").try_bind(root).expect("child"));
            assert!(matches!(
                pool.try_admit(root),
                Err(node::Error::Capacity { available: 0, .. })
            ));
            let Some(Some(node::Reclaim::Reusable(credit))) = slots.cancel() else {
                panic!("reusable child");
            };
            assert!(matches!(
                pool.try_admit(root),
                Err(node::Error::Capacity { available: 0, .. })
            ));
            drop(credit);
            owner
                .as_mut()
                .vacant(root)
                .expect("restored slot")
                .insert(());
            let (bank, mut slots) = owner.as_mut().split();
            let child = slots
                .fresh()
                .expect("next")
                .try_bind(root)
                .expect("restored child");
            child.complete();
            assert!(bank.parts().0.try_admit(root).is_ok());
            assert!(slots.cancel().is_none());
        })
        .expect("native retirement");
}
