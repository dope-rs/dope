mod output;
mod owner;
mod parser;
mod state;

use output::{control, runtime};
use owner::Owner;
use state::State;

use crate::{Failure, manifold::Brand};

pub(crate) struct Spec<'a> {
    input: &'a syn::DeriveInput,
    owners: Vec<Owner<'a>>,
    states: Vec<State<'a>>,
    project: bool,
    brand: Brand,
    coordinate: bool,
    lending: bool,
    core: proc_macro2::TokenStream,
}

pub(crate) fn try_expand(
    mut input: syn::DeriveInput,
    source: proc_macro2::TokenStream,
) -> Result<proc_macro::TokenStream, Failure> {
    let spec = parser::parse(&mut input, source)?;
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
