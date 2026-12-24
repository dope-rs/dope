use std::collections;

pub(crate) struct Names(collections::BTreeSet<String>);

pub(crate) fn collect(tokens: proc_macro2::TokenStream) -> Names {
    let mut names = Names(collections::BTreeSet::new());
    names.scan(tokens);
    names
}

pub(crate) fn frame(tokens: proc_macro2::TokenStream) -> syn::Ident {
    collect(tokens).ident("__frame".into())
}

/// whether `name` occurs anywhere in `tokens`
pub(crate) fn is_in(name: &syn::Ident, tokens: proc_macro2::TokenStream) -> bool {
    tokens.into_iter().any(|token| match token {
        proc_macro2::TokenTree::Group(group) => is_in(name, group.stream()),
        proc_macro2::TokenTree::Ident(id) => id == *name,
        _ => false,
    })
}

impl Names {
    fn scan(&mut self, tokens: proc_macro2::TokenStream) {
        for token in tokens {
            match token {
                proc_macro2::TokenTree::Group(group) => self.scan(group.stream()),
                proc_macro2::TokenTree::Ident(id) => {
                    let mut name = id.to_string();
                    if name.starts_with("r#") {
                        name.drain(..2);
                    }
                    if name.starts_with("__") {
                        self.0.insert(name);
                    }
                }
                proc_macro2::TokenTree::Literal(_) | proc_macro2::TokenTree::Punct(_) => {}
            }
        }
    }

    pub(crate) fn ident(&self, mut name: String) -> syn::Ident {
        use proc_macro2::Span;
        while self.0.contains(&name) {
            name.push('_');
        }
        syn::Ident::new(&name, Span::mixed_site())
    }
}
