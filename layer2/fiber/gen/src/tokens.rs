use proc_macro2::{Span, TokenStream, TokenTree};
use std::{borrow::Cow, collections::BTreeSet};

pub(crate) fn idents<const N: usize, const M: usize>(
    source: TokenStream,
    names: [&str; N],
    extra: [&str; M],
) -> ([syn::Ident; N], [syn::Ident; M]) {
    fn collect<'a>(
        source: TokenStream,
        used: &mut BTreeSet<(&'a str, usize)>,
        names: &[&'a str],
        extra: &[&'a str],
    ) {
        for token in source {
            match token {
                TokenTree::Ident(id) => {
                    let spelling = id.to_string();
                    let spelling = spelling.strip_prefix("r#").unwrap_or(&spelling);
                    let stem = spelling.trim_end_matches('_');
                    for &base in names.iter().chain(extra) {
                        if base.len() >= stem.len() && spelling.starts_with(base) {
                            used.insert((base, spelling.len()));
                        }
                    }
                }
                TokenTree::Group(group) => collect(group.stream(), used, names, extra),
                TokenTree::Punct(_) | TokenTree::Literal(_) => {}
            }
        }
    }
    let mut used = BTreeSet::new();
    collect(source, &mut used, &names, &extra);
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
