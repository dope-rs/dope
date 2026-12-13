extern crate proc_macro;

mod app;
mod failure;
mod manifold;
mod paths;
mod tokens;
mod work;

pub(crate) use failure::Failure;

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
