use core::{future::Future, marker::PhantomData, task::Poll};

use o3::base::{cell::turn, marker::ThreadBound};

use crate::task::{
    Fiber, Task,
    context::{Context, PollCall},
};

mod polls;

struct Domain<'d>(PhantomData<*mut &'d ()>);

impl<'d> turn::Family for Domain<'d> {
    type Input<'turn>
        = Context<'turn, 'd>
    where
        Self: 'turn;
}

pub struct Scope<'d>(PhantomData<*mut &'d ()>);
pub struct Token<'id, 'd>(turn::Access<'id, Domain<'d>>);
pub struct Once<'id>(PhantomData<*mut &'id ()>, ThreadBound);

impl<'d> Scope<'d> {
    pub fn adapt<const N: usize, M, O>(make: M) -> impl Fiber<'d, Output = O>
    where
        M: for<'id> AsyncFnOnce(Token<'id, 'd>, [Once<'id>; N]) -> O,
    {
        Adapter {
            machine: turn::Pair::<Domain<'d>>::adapt(async move |access| {
                let grants = [const { Once(PhantomData, ThreadBound::NEW) }; N];
                make(Token(access), grants).await
            }),
        }
    }

    pub fn child<'a, 'id, F: Fiber<'d>>(
        fiber: F,
        token: &'a mut Token<'id, 'd>,
        grant: Option<Once<'id>>,
    ) -> impl Future<Output = F::Output> + use<'a, 'id, 'd, F> {
        polls::Child {
            task: Task::new(fiber),
            token,
            grant,
        }
    }

    pub fn input<'a, S, A, T, F, M>(_: &'a S, maker: M) -> M
    where
        M: FnOnce((A, &'a S, T)) -> F,
    {
        maker
    }

    pub fn call<A, F>(input: A, maker: impl FnOnce(A) -> F) -> F {
        maker(input)
    }
}

#[pin_project::pin_project]
struct Adapter<M> {
    #[pin]
    machine: M,
}

impl<'d, M: turn::Machine<Domain<'d>>> Fiber<'d> for Adapter<M> {
    type Output = M::Output;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, context) = call.into_parts();
        this.project().machine.poll(context)
    }
}
