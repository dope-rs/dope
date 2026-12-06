use proc_macro2::{Span, TokenStream, TokenTree};
use std::{borrow::Cow, collections::BTreeSet, iter, mem};

use crate::{Failure, failure};

pub(crate) fn ident(source: &TokenStream, name: &str) -> syn::Ident {
    let mut name = Cow::Borrowed(name);
    while any_ident(source.clone(), &mut |spelling| spelling == name) {
        name.to_mut().push('_');
    }
    syn::Ident::new(&name, Span::mixed_site())
}

pub(crate) fn lifetime(source: &TokenStream, name: &str) -> syn::Lifetime {
    let name = ident(source, name);
    syn::Lifetime::new(&format!("'{name}"), name.span())
}

pub(crate) fn idents<const N: usize, const M: usize>(
    source: TokenStream,
    names: [&str; N],
    extra: [&str; M],
) -> ([syn::Ident; N], [syn::Ident; M]) {
    let mut used = BTreeSet::new();
    any_ident(source, &mut |spelling| {
        let stem = spelling.trim_end_matches('_');
        for base in names.iter().chain(&extra) {
            if base.len() >= stem.len() && spelling.starts_with(base) {
                used.insert((*base, spelling.len()));
            }
        }
        false
    });
    let span = Span::mixed_site();
    let fresh = |base: &str| {
        let mut name = Cow::Borrowed(base);
        for (_, length) in used.range((base, base.len())..=(base, usize::MAX)) {
            if name.len() != *length {
                break;
            }
            name.to_mut().push('_');
        }
        syn::Ident::new(&name, span)
    };
    (names.map(fresh), extra.map(fresh))
}

fn any_ident(source: TokenStream, matches: &mut impl FnMut(&str) -> bool) -> bool {
    source.into_iter().any(|token| match token {
        TokenTree::Ident(ident) => {
            let ident = ident.to_string();
            matches(ident.strip_prefix("r#").unwrap_or(&ident))
        }
        TokenTree::Group(group) => any_ident(group.stream(), matches),
        _ => false,
    })
}

pub(crate) struct Code {
    pub(crate) tokens: TokenStream,
    pub(crate) span: Span,
}

pub(crate) struct Value {
    pub(crate) name: syn::Ident,
    pub(crate) value: Code,
}

pub(crate) fn values(list: &mut syn::MetaList, kind: failure::Kind) -> Result<Vec<Value>, Failure> {
    let mut input = mem::take(&mut list.tokens).into_iter();
    let mut values = Vec::new();
    while let Some(token) = input.next() {
        let TokenTree::Ident(name) = token else {
            return Err(Failure::at(token.span(), kind));
        };
        let Some(TokenTree::Punct(equal)) = input.next() else {
            return Err(Failure::at(name.span(), kind));
        };
        if equal.as_char() != '=' {
            return Err(Failure::at(equal.span(), kind));
        }
        let mut body = input
            .by_ref()
            .take_while(|token| !matches!(token, TokenTree::Punct(mark) if mark.as_char() == ','));
        let Some(first) = body.next() else {
            return Err(Failure::at(name.span(), kind));
        };
        values.push(Value {
            name,
            value: Code {
                span: first.span(),
                tokens: iter::once(first).chain(body).collect(),
            },
        });
    }
    Ok(values)
}
