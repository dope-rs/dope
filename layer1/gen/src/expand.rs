use crate::{lower, names};
use std::mem;
use syn::{parse, token};

fn default() -> syn::Path {
    syn::parse_quote!(::dope_fiber)
}

pub(crate) fn home(input: parse::ParseStream<'_>) -> syn::Result<syn::Path> {
    if input.is_empty() {
        return Ok(default());
    }
    input.parse::<syn::Token![crate]>()?;
    input.parse::<syn::Token![=]>()?;
    syn::Path::parse_mod_style(input)
}

pub(crate) struct Scope {
    path: Option<syn::Path>,
    body: syn::Block,
}

pub(crate) fn scope(input: parse::ParseStream<'_>) -> syn::Result<Scope> {
    let path = if input.peek(syn::Token![crate]) && input.peek2(syn::Token![=]) {
        let path = home(input)?;
        input.parse::<syn::Token![;]>()?;
        Some(path)
    } else {
        None
    };
    let body = syn::Block {
        brace_token: token::Brace::default(),
        stmts: syn::Block::parse_within(input)?,
    };
    Ok(Scope { path, body })
}

pub(crate) fn block(
    mut scope: Scope,
    parent: Option<&syn::Path>,
) -> syn::Result<proc_macro2::TokenStream> {
    let path;
    let home = match scope.path.as_ref().or(parent) {
        Some(home) => home,
        None => {
            path = default();
            &path
        }
    };
    let body = &mut scope.body;
    let name = names::frame(quote::quote!(#body));
    lower::walk(home, &name, body)?;
    Ok(quote::quote!(#home::Fiber::new(async move |#name| #body)))
}

fn frame(sig: &syn::Signature) -> Option<&syn::Ident> {
    if let syn::FnArg::Typed(arg) = sig.inputs.pairs().next_back()?.into_value()
        && let syn::Type::Reference(ty) = &*arg.ty
        && ty.mutability.is_some()
        && let syn::Pat::Ident(name) = &*arg.pat
        && name.by_ref.is_none()
        && name.subpat.is_none()
    {
        Some(&name.ident)
    } else {
        None
    }
}

pub(crate) fn body(
    home: &syn::Path,
    mut fun: syn::ItemFn,
) -> syn::Result<proc_macro2::TokenStream> {
    let (Some(_), Some(name)) = (fun.sig.asyncness, frame(&fun.sig).cloned()) else {
        return Err(syn::Error::new_spanned(
            fun.sig,
            "the last argument of a body is its frame, `fiber: &mut Frame`",
        ));
    };
    future(home, &name, &mut fun.sig, &mut fun.block)?;
    Ok(quote::quote!(#fun))
}

/// an `async fn` without its second copy of each argument
fn future(
    home: &syn::Path,
    name: &syn::Ident,
    sig: &mut syn::Signature,
    body: &mut syn::Block,
) -> syn::Result<()> {
    sig.asyncness = None;
    bind(sig, body);
    lower::walk(home, name, body)?;
    let output = result(&mut sig.output);
    sig.output = syn::parse_quote!(-> impl ::core::future::Future<Output = #output>);
    *body = syn::parse_quote!({ async move #body });
    Ok(())
}

fn attr(meta: &syn::Meta) -> syn::Result<()> {
    let name = meta.path().get_ident().map(ToString::to_string);
    match (name.as_deref(), meta) {
        (
            Some(
                "cfg" | "doc" | "allow" | "expect" | "warn" | "deny" | "forbid" | "inline" | "cold"
                | "must_use" | "deprecated" | "track_caller",
            ),
            _,
        ) => Ok(()),
        (Some("cfg_attr"), syn::Meta::List(list)) => {
            use syn::punctuated::Punctuated;
            let attrs =
                list.parse_args_with(Punctuated::<syn::Meta, syn::Token![,]>::parse_terminated)?;
            for pair in attrs.pairs().skip(1) {
                attr(pair.into_value())?;
            }
            Ok(())
        }
        _ => Err(syn::Error::new_spanned(
            meta,
            "`#[fiber]` cannot know what this attribute does to an async function",
        )),
    }
}

fn result(output: &mut syn::ReturnType) -> syn::Type {
    match mem::replace(output, syn::ReturnType::Default) {
        syn::ReturnType::Default => syn::parse_quote!(()),
        syn::ReturnType::Type(_, ty) => *ty,
    }
}

pub(crate) fn fiber(
    home: &syn::Path,
    mut fun: syn::ItemFn,
) -> syn::Result<proc_macro2::TokenStream> {
    for a in &fun.attrs {
        attr(&a.meta)?;
    }
    let sig = &mut fun.sig;
    if sig.asyncness.take().is_none() {
        return Err(syn::Error::new(
            sig.fn_token.span,
            "apply #[fiber] directly to an async fn",
        ));
    }
    let body = &mut fun.block;
    bind(sig, body);
    let output = result(&mut sig.output);
    sig.output = syn::parse_quote!(-> impl #home::Op<Output = #output>);
    let name = names::frame(quote::quote!(#sig #body));
    lower::walk(home, &name, body)?;
    let kind = if is_opaque(quote::quote!(#output)) {
        None
    } else {
        Some(quote::quote!(::<#output, _>))
    };
    let op = quote::quote!(#home::Fiber::new #kind (async move |#name| #body));
    body.stmts.clear();
    body.stmts
        .push(syn::Stmt::Expr(syn::Expr::Verbatim(op), None));
    Ok(quote::quote!(#fun))
}

fn is_opaque(tokens: proc_macro2::TokenStream) -> bool {
    use proc_macro2::TokenTree;
    tokens.into_iter().any(|token| match token {
        TokenTree::Group(group) => is_opaque(group.stream()),
        TokenTree::Ident(id) => id == "impl",
        TokenTree::Literal(_) | TokenTree::Punct(_) => false,
    })
}

/// leading plain arguments stay in place, the rest is bound by `match`; all drop last to first
fn bind(sig: &mut syn::Signature, body: &mut syn::Block) {
    let recv = matches!(sig.inputs.get(0), Some(syn::FnArg::Receiver(_)));
    let mut stays = Vec::new();
    if sig.inputs.len() > usize::from(recv) {
        use crate::names::collect;
        let used = collect(quote::quote!(#sig #body));
        for pair in sig.inputs.pairs().skip(usize::from(recv)) {
            use crate::names::is_in;
            match pair.into_value() {
                syn::FnArg::Typed(arg)
                    if let syn::Pat::Ident(name) = &*arg.pat
                        && name.by_ref.is_none()
                        && name.mutability.is_none()
                        && name.subpat.is_none()
                        && is_in(&name.ident, quote::quote!(#body)) =>
                {
                    stays.push(name.ident.clone());
                }
                _ => break,
            }
        }
        let first = usize::from(recv) + stays.len();
        for (i, pair) in sig.inputs.pairs_mut().enumerate().skip(first).rev() {
            if let syn::FnArg::Typed(arg) = pair.into_value() {
                use crate::lower::take;
                use syn::ExprMatch;
                let name = used.ident(format!("__arg{i}"));
                let pat = mem::replace(&mut *arg.pat, syn::parse_quote!(#name));
                let mut bind: ExprMatch = syn::parse_quote!(match { #name } {});
                bind.arms.push(syn::Arm {
                    attrs: Vec::new(),
                    pat,
                    fat_arrow_token: token::FatArrow(name.span()),
                    body: Box::new(take(body, None, Vec::new())),
                    comma: None,
                });
                body.stmts
                    .push(syn::Stmt::Expr(syn::Expr::Match(bind), None));
            }
        }
    }
    if recv {
        body.stmts.insert(0, syn::parse_quote!(let _ = &self;));
    }
    for name in stays {
        body.stmts.insert(0, syn::parse_quote!(let _ = &#name;));
    }
}

/// nested pairs, `(A, (B, C))`: the tuples that are a `Resource`
fn shape<T: quote::ToTokens>(values: &[T]) -> proc_macro2::TokenStream {
    match values {
        [first, rest @ ..] if !rest.is_empty() => {
            let rest = shape(rest);
            quote::quote!((#first, #rest))
        }
        _ => quote::quote!(#(#values)*),
    }
}

pub(crate) fn service(
    home: &syn::Path,
    mut group: syn::ItemImpl,
) -> syn::Result<proc_macro2::TokenStream> {
    use syn::{ImplItem, ReceiverKind, punctuated::Pair};
    let [ImplItem::Fn(method)] = &mut group.items[..] else {
        return Err(syn::Error::new_spanned(
            group,
            "write one serve method in the service impl",
        ));
    };
    let sig = &mut method.sig;
    let named = frame(sig).cloned();
    if named.is_some() {
        sig.inputs.pop();
    }
    let mut inputs = sig.inputs.pairs().map(Pair::into_value);
    if sig.asyncness.is_none()
        || sig.ident != "serve"
        || group.trait_.is_some()
        || !sig.generics.params.is_empty()
        || sig.generics.where_clause.is_some()
        || sig.variadic.is_some()
        || !matches!(inputs.next(), Some(syn::FnArg::Receiver(r))
            if matches!(r.kind, ReceiverKind::Reference(_, None, Some(_))))
        || inputs.len() == 0
    {
        return Err(syn::Error::new_spanned(
            sig,
            "expected async fn serve(&mut self, name: Type, ...)",
        ));
    }
    let mut pats = Vec::with_capacity(inputs.len());
    let mut types = Vec::with_capacity(inputs.len());
    for input in inputs {
        if let syn::FnArg::Typed(arg) = input
            && matches!(&*arg.pat, syn::Pat::Ident(_))
            && !matches!(&*arg.ty, syn::Type::Infer(_))
        {
            pats.push(&arg.pat);
            types.push(&arg.ty);
        } else {
            return Err(syn::Error::new_spanned(
                input,
                "write one named parameter with its type per input",
            ));
        }
    }
    let pat = shape(&pats);
    let input = shape(&types);
    let output = result(&mut sig.output);
    let body = &mut method.block;
    let name = match named {
        Some(name) => name,
        None => names::frame(quote::quote!(#pat #body)),
    };
    sig.inputs = syn::parse_quote!(&mut self, #pat: Self::Input, #name: &mut #home::Frame);
    sig.output = syn::parse_quote!(-> Self::Output);
    future(home, &name, sig, body)?;
    group.trait_ = Some((
        syn::parse_quote!(#home::Service),
        token::For(sig.ident.span()),
    ));
    group.items.push(ImplItem::Verbatim(quote::quote! {
        type Input = #input;
        type Output = #output;
    }));
    Ok(quote::quote!(#group))
}
