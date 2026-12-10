mod output;
mod owner;
mod parser;
mod state;

use output::{control::Control, runtime};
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
    let control = Control::new(&spec);
    let (fields, view) = control.fields()?;
    let runtime = runtime::generate(&spec, &control);
    Ok(quote::quote! {
        #fields
        const _: () = {
            #view
            #runtime
        };
    }
    .into())
}
