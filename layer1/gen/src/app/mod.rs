mod output;
mod owner;
mod parser;
mod state;

use output::{control::Control, runtime};
pub(super) use owner::Owner;
pub(super) use state::State;

use crate::manifold::Brand;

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

impl Spec {
    pub(crate) fn expand(input: syn::DeriveInput) -> proc_macro::TokenStream {
        let spec = match parser::parse(input) {
            Ok(spec) => spec,
            Err(failure) => return failure.emit(),
        };
        let control = Control::new(&spec);
        let (fields, view) = match control.fields() {
            Ok(fields) => fields,
            Err(failure) => return failure.emit(),
        };
        let runtime = runtime::generate(&spec, &control);
        quote::quote! {
            #fields
            const _: () = {
                #view
                #runtime
            };
        }
        .into()
    }
}
