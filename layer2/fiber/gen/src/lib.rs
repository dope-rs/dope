extern crate proc_macro;
mod failure;
mod fiber;
mod tokens;
use crate::{failure::Failure, fiber::macros};
use proc_macro::TokenStream;

/// Lowers an `async fn` into a driver-scoped fiber.
/// Arguments must bind names (`name @ pattern`); the fiber owns arguments before applying patterns.
#[proc_macro_attribute]
pub fn fiber_fn(attr: TokenStream, input: TokenStream) -> TokenStream {
    let item = syn::parse_macro_input!(input as syn::Item);
    macros::attribute(attr, item).unwrap_or_else(Failure::emit)
}

/// Lowers an `async move` block into a driver-scoped fiber.
/// Only fibers may be awaited; immediately awaited non-move `async` blocks
/// share the enclosing fiber's brand and application budget.
#[proc_macro]
pub fn fiber(input: TokenStream) -> TokenStream {
    use proc_macro::{Delimiter, Group, TokenTree};

    let result = syn::parse::<macros::Call>(input)
        .map_err(|error| error.into_compile_error().into())
        .and_then(|call| call.try_expand().map_err(Failure::emit));
    result.unwrap_or_else(|error| TokenTree::Group(Group::new(Delimiter::Brace, error)).into())
}

#[proc_macro]
pub fn probe(input: TokenStream) -> TokenStream {
    let path = syn::parse_macro_input!(input as syn::Path);
    quote::quote! {
        use #path::{
            dope::core::{driver::schedule::clock::timer::delay, o3::base::Either},
            session::Drive,
            task::{Fiber, Race, Task, context::PollCall, time::sleep::Sleep},
        };
        use dope_test::turn::{Harness, Run};
        use std::{cell::Cell, task::Poll};

        pub trait Probe {
            fn within<'d, F: Fiber<'d>>(&self, fiber: F) -> Within<'d, F>;

            fn poll_once<'d, F: Fiber<'d>>(
                &self,
                fiber: F,
            ) -> impl Fiber<'d, Output = Option<F::Output>> {
                Once(Some(fiber))
            }

            fn try_run<'d, F: Fiber<'d>>(
                &self,
                app: &mut impl Drive<'d>,
                fiber: F,
            ) -> Result<F::Output, Run> {
                app.drive((), self.within(fiber))
                    .map_err(Run::Drive)?
                    .map_err(Run::Timer)?
                    .ok_or(Run::Deadline)
            }
        }

        impl Probe for Harness {
            fn within<'d, F: Fiber<'d>>(&self, fiber: F) -> Within<'d, F> {
                let timer = Delay { duration: self.guard(), timer: None };
                Within(Task::new(Race::new(fiber, timer)))
            }
        }

        #[pin_project::pin_project]
        pub struct Within<'d, F>(#[pin] Task<Race<F, Delay<'d>>>);

        impl<'d, F: Fiber<'d>> Fiber<'d> for Within<'d, F> {
            type Output = Result<Option<F::Output>, delay::Error>;

            fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
                let (this, admit) = call.into_admit();
                admit.poll(this.project().0).0.map(|result| match result {
                    Either::Left(output) => Ok(Some(output)),
                    Either::Right(result) => result.map(|()| None),
                })
            }
        }

        struct Delay<'d> {
            duration: std::time::Duration,
            timer: Option<Sleep<'d>>,
        }

        impl<'d> Fiber<'d> for Delay<'d> {
            type Output = Result<(), delay::Error>;

            fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
                let (this, cx) = call.into_parts();
                let this = this.get_mut();
                let timer = match &mut this.timer {
                    Some(timer) => timer,
                    None => {
                        let clock = cx.driver().driver_ref().timer();
                        this.timer.insert(Sleep::new(clock, this.duration)?)
                    }
                };
                timer.poll_sleep(cx).map(Ok)
            }
        }

        #[pin_project::pin_project]
        struct Once<F>(#[pin] Option<F>);

        impl<'d, F: Fiber<'d>> Fiber<'d> for Once<F> {
            type Output = Option<F::Output>;

            fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
                let (this, admit) = call.into_admit();
                let mut slot = this.project().0;
                Poll::Ready(match admit.poll_slot(slot.as_mut()) {
                    Poll::Ready(value) => Some(value),
                    Poll::Pending => {
                        slot.set(None);
                        None
                    }
                })
            }
        }

        #[pin_project::pin_project]
        pub struct Counted<'a, F> {
            #[pin]
            fiber: Task<F>,
            polls: &'a Cell<usize>,
        }

        impl<'a, F> Counted<'a, F> {
            pub fn new(fiber: F, polls: &'a Cell<usize>) -> Self {
                Self { fiber: Task::new(fiber), polls }
            }
        }

        impl<'d, F: Fiber<'d>> Fiber<'d> for Counted<'_, F> {
            type Output = F::Output;

            fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
                let (this, admit) = call.into_admit();
                let this = this.project();
                this.polls.set(this.polls.get() + 1);
                admit.poll(this.fiber).0
            }
        }

        #[derive(Debug, Default)]
        pub struct Yield(bool);

        impl Yield {
            pub const fn new() -> Self {
                Self(false)
            }
        }

        impl<'d> Fiber<'d> for Yield {
            type Output = ();

            fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<()> {
                let (mut this, cx) = call.into_parts();
                if this.0 {
                    Poll::Ready(())
                } else {
                    this.0 = true;
                    cx.wake();
                    Poll::Pending
                }
            }
        }
    }
    .into()
}
