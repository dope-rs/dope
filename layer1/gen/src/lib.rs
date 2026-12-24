//! the macros of `dope-fiber`

mod expand;
mod input;
mod lower;
mod names;

fn emit(result: syn::Result<proc_macro2::TokenStream>) -> proc_macro::TokenStream {
    match result {
        Ok(tokens) => tokens.into(),
        Err(error) => error.into_compile_error().into(),
    }
}

#[proc_macro_attribute]
pub fn fiber(
    attr: proc_macro::TokenStream,
    input: proc_macro::TokenStream,
) -> proc_macro::TokenStream {
    let home = syn::parse_macro_input!(attr with expand::home);
    emit(expand::fiber(&home, syn::parse_macro_input!(input)))
}

#[proc_macro_attribute]
pub fn body(
    attr: proc_macro::TokenStream,
    input: proc_macro::TokenStream,
) -> proc_macro::TokenStream {
    let home = syn::parse_macro_input!(attr with expand::home);
    emit(expand::body(&home, syn::parse_macro_input!(input)))
}

#[proc_macro]
pub fn block(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    let scope = syn::parse_macro_input!(input with expand::scope);
    emit(expand::block(scope, None))
}

#[proc_macro_attribute]
pub fn service(
    attr: proc_macro::TokenStream,
    input: proc_macro::TokenStream,
) -> proc_macro::TokenStream {
    let home = syn::parse_macro_input!(attr with expand::home);
    emit(expand::service(&home, syn::parse_macro_input!(input)))
}
