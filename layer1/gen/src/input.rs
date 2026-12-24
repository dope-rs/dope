use syn::{parse, punctuated, visit_mut};

pub(crate) enum Form {
    List,
    Vector,
    Choice(bool),
    Literal,
}

pub(crate) fn form(path: &syn::Path) -> Option<Form> {
    let mut parts = path.segments.pairs();
    let id = &parts.next_back()?.into_value().ident;
    let known = match parts.next() {
        None => path.leading_colon.is_none(),
        Some(root) => {
            let root = &root.into_value().ident;
            parts.len() == 0 && ["core", "std", "alloc"].iter().any(|name| root == name)
        }
    };
    let form = match id.to_string().as_str() {
        "matches" => Form::Choice(false),
        "assert_matches" | "debug_assert_matches" => Form::Choice(true),
        "vec" => Form::Vector,
        "stringify" => Form::Literal,
        "assert" | "assert_eq" | "assert_ne" | "dbg" | "debug_assert" | "debug_assert_eq"
        | "debug_assert_ne" | "eprint" | "eprintln" | "format" | "format_args" | "panic"
        | "print" | "println" | "todo" | "unimplemented" | "unreachable" | "write" | "writeln" => {
            Form::List
        }
        _ => return None,
    };
    known.then_some(form)
}

pub(crate) fn turn(mac: &mut syn::Macro, walk: &mut impl visit_mut::VisitMut, form: Form) {
    let tokens = match form {
        Form::Literal => return,
        Form::Choice(message) => choice(mac, walk, message),
        Form::Vector => vector(mac, walk),
        Form::List => mac
            .parse_body_with(punctuated::Punctuated::parse_terminated)
            .map(|args| values(args, walk)),
    };
    if let Ok(tokens) = tokens {
        mac.tokens = tokens;
    }
}

fn values(
    mut args: punctuated::Punctuated<syn::Expr, syn::Token![,]>,
    walk: &mut impl visit_mut::VisitMut,
) -> proc_macro2::TokenStream {
    for pair in args.pairs_mut() {
        walk.visit_expr_mut(pair.into_value());
    }
    quote::quote!(#args)
}

fn vector(
    mac: &syn::Macro,
    walk: &mut impl visit_mut::VisitMut,
) -> syn::Result<proc_macro2::TokenStream> {
    let (args, repeat) = mac.parse_body_with(|input: parse::ParseStream<'_>| {
        let mut args = punctuated::Punctuated::new();
        while !input.is_empty() {
            args.push_value(input.parse()?);
            if input.is_empty() {
                break;
            }
            if args.len() == 1 && input.peek(syn::Token![;]) {
                let semi: syn::Token![;] = input.parse()?;
                let count: syn::Expr = input.parse()?;
                return Ok((args, Some((semi, count))));
            }
            args.push_punct(input.parse()?);
        }
        Ok((args, None))
    })?;
    let args = values(args, walk);
    Ok(if let Some((semi, mut count)) = repeat {
        walk.visit_expr_mut(&mut count);
        quote::quote!(#args #semi #count)
    } else {
        args
    })
}

fn choice(
    mac: &syn::Macro,
    walk: &mut impl visit_mut::VisitMut,
    message: bool,
) -> syn::Result<proc_macro2::TokenStream> {
    let (mut value, comma, pat, guard, end, tail) =
        mac.parse_body_with(|input: parse::ParseStream<'_>| {
            use syn::Pat;
            let value: syn::Expr = input.parse()?;
            let comma: syn::Token![,] = input.parse()?;
            let pat = Pat::parse_multi_with_leading_vert(input)?;
            let guard = if input.peek(syn::Token![if]) {
                Some((
                    input.parse::<syn::Token![if]>()?,
                    input.parse::<syn::Expr>()?,
                ))
            } else {
                None
            };
            let end: Option<syn::Token![,]> = input.parse()?;
            let tail = if message && end.is_some() {
                Some(punctuated::Punctuated::parse_terminated(input)?)
            } else {
                None
            };
            Ok((value, comma, pat, guard, end, tail))
        })?;
    walk.visit_expr_mut(&mut value);
    let guard = guard.map(|(token, mut expr)| {
        walk.visit_expr_mut(&mut expr);
        quote::quote!(#token #expr)
    });
    let args = tail.map(|args| values(args, walk));
    Ok(quote::quote!(#value #comma #pat #guard #end #args))
}
