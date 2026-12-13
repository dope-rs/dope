use std::borrow::Cow;

use proc_macro2::{Span, TokenStream, TokenTree};

use crate::{
    Failure,
    failure::{App, Manifold},
};

pub(crate) struct Brand {
    lifetime: syn::Lifetime,
    added: bool,
    used: Vec<String>,
    pub(crate) app: syn::Ident,
    pub(crate) field: syn::Ident,
    pub(crate) owner: syn::Ident,
}

impl Brand {
    pub(crate) fn try_new(
        generics: &syn::Generics,
        driver: Option<syn::Ident>,
        source: TokenStream,
    ) -> Result<Self, Failure> {
        let mut params = generics.lifetimes();
        let selected =
            params.find(|param| driver.as_ref().is_none_or(|id| param.lifetime.ident == *id));
        match driver {
            Some(name) if selected.is_none() => {
                return Err(Failure::new(&name, Manifold::Lifetime));
            }
            None if params.next().is_some() => {
                return Err(Failure::new(generics, App::DriverLifetime));
            }
            _ => {}
        }
        let mut used = Vec::new();
        collect(source, &mut used);
        Ok(Self {
            lifetime: selected.map_or_else(
                || lifetime(ident(&used, "__d")),
                |param| param.lifetime.clone(),
            ),
            added: selected.is_none(),
            app: ident(&used, "__app"),
            field: ident(&used, "__field"),
            owner: ident(&used, "__owner"),
            used,
        })
    }

    pub(crate) fn lifetime(&self) -> &syn::Lifetime {
        &self.lifetime
    }

    pub(crate) fn fresh(&self, name: &str) -> syn::Lifetime {
        lifetime(self.ident(name))
    }

    pub(crate) fn ident(&self, name: &str) -> syn::Ident {
        ident(&self.used, name)
    }

    pub(crate) fn generics(&self, source: &syn::Generics) -> syn::Generics {
        let mut generics = source.clone();
        let lifetime = &self.lifetime;
        if self.added {
            generics.params.insert(0, syn::parse_quote!(#lifetime));
        }
        generics
    }
}

fn collect(source: TokenStream, used: &mut Vec<String>) {
    for token in source {
        match token {
            TokenTree::Ident(id) => {
                let mut name = id.to_string();
                if name.starts_with("r#") {
                    name.drain(..2);
                }
                if name.starts_with("__") || name.trim_end_matches('_') == "root" {
                    used.push(name);
                }
            }
            TokenTree::Group(group) => collect(group.stream(), used),
            TokenTree::Punct(_) | TokenTree::Literal(_) => {}
        }
    }
}

fn ident(used: &[String], name: &str) -> syn::Ident {
    let mut name = Cow::Borrowed(name);
    while used.iter().any(|prior| prior == name.as_ref()) {
        name.to_mut().push('_');
    }
    syn::Ident::new(&name, Span::mixed_site())
}

fn lifetime(ident: syn::Ident) -> syn::Lifetime {
    syn::Lifetime {
        apostrophe: ident.span(),
        ident,
    }
}
