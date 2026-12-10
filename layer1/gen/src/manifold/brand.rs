use std::borrow::Cow;

use proc_macro2::Span;

use crate::{
    Failure,
    failure::{App, Manifold},
    tokens,
};

pub(crate) struct Brand {
    lifetime: syn::Lifetime,
    added: bool,
    used: Vec<(usize, syn::Ident)>,
}

impl Brand {
    pub(crate) fn try_new(
        generics: &syn::Generics,
        driver: Option<syn::Ident>,
        source: proc_macro2::TokenStream,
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
        tokens::visit_idents(source, &mut |(id, name)| {
            if name.starts_with("__") || name.trim_end_matches('_') == "root" {
                used.push((name.len(), id));
            }
        });
        Ok(Self {
            lifetime: selected.map_or_else(
                || lifetime(ident(&used, "__d")),
                |param| param.lifetime.clone(),
            ),
            added: selected.is_none(),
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

fn ident(used: &[(usize, syn::Ident)], name: &str) -> syn::Ident {
    let mut name = Cow::Borrowed(name);
    while used
        .iter()
        .any(|(len, id)| *len == name.len() && id.to_string().ends_with(name.as_ref()))
    {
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
