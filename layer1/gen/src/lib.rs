extern crate proc_macro;

mod app;
mod failure;
mod fiber;
mod manifold;
mod paths;
mod tokens;
mod work;

pub(crate) use failure::Failure;

use crate::fiber::macros;
use proc_macro::TokenStream;

/// Lowers an `async fn` into a driver-scoped fiber.
/// Arguments must bind names (`name @ pattern`); the fiber owns arguments before applying patterns.
#[proc_macro_attribute]
pub fn fiber_fn(attr: TokenStream, input: TokenStream) -> TokenStream {
    let item = syn::parse_macro_input!(input as syn::ItemFn);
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

/// Retained manifold owners must be structurally pinned.
/// `#[coordinate]` reserves `<snake_case_app>_coord::Fields`.
/// The view requires all generic arguments, including defaults.
#[proc_macro_derive(Application, attributes(app, coordinate, dispatcher))]
pub fn application(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    let source = input.clone();
    let input = syn::parse_macro_input!(input as syn::DeriveInput);
    app::try_expand(input, source.into()).unwrap_or_else(Failure::emit)
}

/// Generates a minimal fair selector from a fieldless work enum.
#[proc_macro_derive(WorkGraph, attributes(work))]
pub fn work_graph(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    let input = syn::parse_macro_input!(input as syn::DeriveInput);
    work::expand(input)
}
