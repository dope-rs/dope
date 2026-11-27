use proc_macro2::TokenStream;

use crate::{Failure, failure::Work, paths, tokens};

fn core(input: &syn::DeriveInput) -> Result<TokenStream, Failure> {
    let mut core = None;
    for attr in input
        .attrs
        .iter()
        .filter(|attr| attr.path().is_ident("work"))
    {
        let syn::Meta::List(list) = &attr.meta else {
            return Err(Failure::new(attr, Work::Setting));
        };
        for value in tokens::values(list, |span| Failure::at(span, Work::Setting))? {
            if value.name != "core" {
                return Err(Failure::new(&value.name, Work::Setting));
            }
            if core.replace(value.value.tokens).is_some() {
                return Err(Failure::new(&value.name, Work::DuplicateCore));
            }
        }
    }
    Ok(core.unwrap_or_else(|| paths::core(None)))
}

pub(crate) fn expand(input: syn::DeriveInput) -> proc_macro::TokenStream {
    match generate(input) {
        Ok(tokens) => tokens.into(),
        Err(failure) => failure.emit(),
    }
}

fn generate(input: syn::DeriveInput) -> Result<TokenStream, Failure> {
    let core = core(&input)?;
    if !input.generics.params.is_empty() {
        return Err(Failure::new(&input.generics, Work::Generics));
    }
    let vars = match input.data {
        syn::Data::Enum(data) => data.variants,
        syn::Data::Struct(data) => {
            return Err(Failure::new(&data.struct_token, Work::Enum));
        }
        syn::Data::Union(data) => {
            return Err(Failure::new(&data.union_token, Work::Enum));
        }
    };
    for var in &vars {
        if !matches!(var.fields, syn::Fields::Unit) {
            return Err(Failure::new(var, Work::Field));
        }
    }
    if !(2..=256).contains(&vars.len()) {
        return Err(Failure::new(&vars, Work::Count));
    }
    let Some(first) = vars.first() else {
        return Err(Failure::new(&vars, Work::Count));
    };
    let first = &first.ident;
    let name = input.ident;
    let graph = quote::format_ident!("{}Graph", name);
    let vis = input.vis;
    let slots = vars.len();
    let names: Vec<_> = vars.iter().map(|var| &var.ident).collect();
    let next = names
        .iter()
        .zip(names.iter().cycle().skip(1))
        .map(|(at, next)| quote::quote!(Self::#at => Self::#next,));
    Ok(quote::quote! {
        #vis type #graph = #core::executor::work::Arbiter<#name>;

        impl #core::executor::work::Cycle for #name {
            const FIRST: Self = Self::#first;
            const SLOTS: ::core::primitive::usize = #slots;

            fn next(self) -> Self {
                match self { #(#next)* }
            }
        }

        const _: () = ::core::assert!(::core::mem::size_of::<#graph>() == 1);
    })
}
