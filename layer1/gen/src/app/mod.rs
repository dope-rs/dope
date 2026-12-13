mod output;
mod owner;
mod parser;
mod state;

use output::{control, runtime};
pub(super) use owner::Owner;
pub(super) use state::State;

use crate::{Failure, manifold::Brand};

pub(crate) struct Spec {
    name: syn::Ident,
    generics: syn::Generics,
    owners: Vec<Owner>,
    states: Vec<State>,
    brand: Brand,
    coordinate: bool,
    lending: bool,
    core: proc_macro2::TokenStream,
}

pub(crate) fn try_expand(
    input: syn::DeriveInput,
    source: proc_macro2::TokenStream,
) -> Result<proc_macro::TokenStream, Failure> {
    let spec = parser::parse(input, source)?;
    let (fields, view, park) = control::generate(&spec)?;
    let runtime = runtime::generate(&spec, park);
    Ok(quote::quote! {
        #fields
        const _: () = {
            #view
            #runtime
        };
    }
    .into())
}
