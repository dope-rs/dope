use proc_macro2::{Span, TokenStream, TokenTree};
use std::{iter, mem};

use crate::{Failure, failure};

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
