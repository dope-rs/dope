use std::mem;

use proc_macro2::TokenStream;
use syn::{
    self, parse, parse_quote, parse_quote_spanned, punctuated, spanned::Spanned, visit_mut,
    visit_mut::VisitMut as _,
};

use crate::{
    Failure,
    failure::Fiber,
    fiber::input::{Expressions, Logging, MatchAssert, Matches, VecInput},
};

pub(crate) struct Lower<'a> {
    brand: &'a syn::Ident,
    brand_ty: &'a syn::Ident,
    failure: Option<Failure>,
    synchronous: bool,
    repeat: bool,
    guard: bool,
    grants: Vec<syn::Ident>,
    setup: TokenStream,
}

impl<'a> Lower<'a> {
    pub(crate) fn try_lower(
        brand: &'a syn::Ident,
        brand_ty: &'a syn::Ident,
        block: &mut syn::Block,
    ) -> Result<(Vec<syn::Ident>, TokenStream), Failure> {
        let mut lower = Self {
            brand,
            brand_ty,
            failure: None,
            synchronous: false,
            repeat: false,
            guard: false,
            grants: Vec::new(),
            setup: TokenStream::new(),
        };
        lower.visit_block_mut(block);
        lower.failure.map_or(Ok((lower.grants, lower.setup)), Err)
    }

    pub(super) fn try_guard(&mut self, node: &mut syn::Expr) -> Result<(), Failure> {
        let guard = mem::replace(&mut self.guard, true);
        let result = self.try_expr(node);
        self.guard = guard;
        result
    }

    fn grant(&mut self) -> TokenStream {
        if self.repeat {
            return quote::quote!(::core::option::Option::None);
        }
        let name = quote::format_ident!("{}_{}", self.brand, self.grants.len());
        let grant = quote::quote!(::core::option::Option::Some(#name));
        let value = if self.guard {
            self.setup.extend(quote::quote!(let mut #name = #grant;));
            quote::quote!(#name.take())
        } else {
            grant
        };
        self.grants.push(name);
        value
    }

    pub(super) fn try_expr(&mut self, node: &mut syn::Expr) -> Result<(), Failure> {
        self.visit_expr_mut(node);
        self.failure.take().map_or(Ok(()), Err)
    }

    pub(super) fn try_attrs(attrs: &[syn::Attribute]) -> Result<(), Failure> {
        attrs.iter().try_for_each(|attr| Self::try_meta(&attr.meta))
    }

    fn try_meta(meta: &syn::Meta) -> Result<(), Failure> {
        if [
            "cfg",
            "doc",
            "allow",
            "expect",
            "warn",
            "deny",
            "forbid",
            "inline",
            "cold",
            "must_use",
            "deprecated",
            "track_caller",
        ]
        .iter()
        .any(|name| meta.path().is_ident(name))
        {
            return Ok(());
        }
        let syn::Meta::List(list) = meta else {
            return Err(Failure::new(meta, Fiber::Attribute));
        };
        if !list.path.is_ident("cfg_attr") {
            return Err(Failure::new(meta, Fiber::Attribute));
        }
        let attrs = list
            .parse_args_with(punctuated::Punctuated::<syn::Meta, syn::Token![,]>::parse_terminated)
            .map_err(|source| Failure::Syntax {
                source,
                kind: Fiber::Attribute,
            })?;
        attrs.iter().skip(1).try_for_each(Self::try_meta)
    }

    fn nested(&mut self, node: &impl Spanned, attrs: &[syn::Attribute], is_async: bool) {
        if self.failure.is_none() {
            self.failure = Self::try_attrs(attrs)
                .err()
                .or_else(|| is_async.then(|| Failure::new(node, Fiber::AsyncScope)));
        }
    }

    /// An immediately awaited lexical scope keeps the parent's affine brand.
    /// Attributes cannot replace its audited syntax after this lowering.
    fn scope(node: &mut syn::Expr) -> Option<&mut syn::ExprAsync> {
        match node {
            syn::Expr::Async(scope) if scope.capture.is_none() && scope.attrs.is_empty() => {
                Some(scope)
            }
            syn::Expr::Paren(paren) if paren.attrs.is_empty() => Self::scope(&mut paren.expr),
            syn::Expr::Group(group) if group.attrs.is_empty() => Self::scope(&mut group.expr),
            _ => None,
        }
    }

    /// Checks arguments before logging expands inside a synchronous unit closure.
    fn try_logging(
        &mut self,
        node: &mut syn::Macro,
        attrs: &[syn::Attribute],
    ) -> Result<syn::Expr, Failure> {
        Self::try_attrs(attrs)?;
        let Logging(mut entries) = Self::parse(mem::take(&mut node.tokens), Fiber::MacroControl)?;
        let sync = mem::replace(&mut self.synchronous, true);
        let mut tokens = TokenStream::new();
        for (prefix, value) in &mut entries {
            self.try_expr(value)?;
            tokens.extend(quote::quote!(#prefix #value,));
        }
        self.synchronous = sync;
        let path = &node.path;
        Ok(parse_quote!((|| -> () { #path!(#tokens); })()))
    }
}

impl visit_mut::VisitMut for Lower<'_> {
    fn visit_attributes_mut(&mut self, attrs: &mut Vec<syn::Attribute>) {
        if self.failure.is_none() {
            self.failure = Self::try_attrs(attrs).err();
        }
    }

    /// Evaluates await operands before borrowing the brand, preserving temporaries.
    /// Immediate lexical scopes retain the same frame; only fiber awaits spend credit.
    fn visit_expr_mut(&mut self, node: &mut syn::Expr) {
        if self.failure.is_some() {
            return;
        }
        if self.synchronous
            && matches!(
                node,
                syn::Expr::Await(_)
                    | syn::Expr::Return(_)
                    | syn::Expr::Break(_)
                    | syn::Expr::Continue(_)
                    | syn::Expr::Try(_)
            )
        {
            self.failure = Some(Failure::new(node, Fiber::MacroControl));
            return;
        }
        match node {
            syn::Expr::Async(scope) => self.failure = Some(Failure::new(scope, Fiber::AsyncScope)),
            syn::Expr::Loop(_) | syn::Expr::While(_) => {
                let repeat = mem::replace(&mut self.repeat, true);
                visit_mut::visit_expr_mut(self, node);
                self.repeat = repeat;
            }
            syn::Expr::ForLoop(for_loop) => {
                self.visit_attributes_mut(&mut for_loop.attrs);
                if let Some(label) = &mut for_loop.label {
                    self.visit_label_mut(label);
                }
                self.visit_pat_mut(&mut for_loop.pat);
                self.visit_expr_mut(&mut for_loop.expr);
                let repeat = mem::replace(&mut self.repeat, true);
                self.visit_block_mut(&mut for_loop.body);
                self.repeat = repeat;
            }
            syn::Expr::Macro(value) if Self::is_logging(&value.mac) => {
                match self.try_logging(&mut value.mac, &value.attrs) {
                    Ok(mut lowered) => {
                        if !value.attrs.is_empty() {
                            let attrs = &value.attrs;
                            lowered = parse_quote!({ #(#attrs)* #lowered });
                        }
                        *node = lowered;
                    }
                    Err(failure) => self.failure = Some(failure),
                }
            }
            syn::Expr::Await(awaited) => {
                self.visit_attributes_mut(&mut awaited.attrs);
                if awaited.attrs.is_empty()
                    && let Some(scope) = Self::scope(&mut awaited.base)
                {
                    self.visit_block_mut(&mut scope.block);
                    return;
                }
                self.visit_expr_mut(&mut awaited.base);
                if self.failure.is_some() {
                    return;
                }
                let brand = self.brand;
                let brand_ty = self.brand_ty;
                let grant = self.grant();
                let span = awaited.await_token.span;
                let mut base = &*awaited.base;
                while let syn::Expr::Paren(paren) = base
                    && paren.attrs.is_empty()
                {
                    base = &paren.expr;
                }
                let attrs = &awaited.attrs;
                *node = parse_quote_spanned! {span=>
                    #(#attrs)* #brand_ty::child(#base, &mut #brand, #grant).await
                };
            }
            _ => visit_mut::visit_expr_mut(self, node),
        }
    }

    fn visit_pat_guard_mut(&mut self, node: &mut syn::PatGuard) {
        self.visit_attributes_mut(&mut node.attrs);
        self.visit_pat_mut(&mut node.pat);
        self.failure = self.try_guard(&mut node.guard).err();
    }

    fn visit_stmt_mut(&mut self, node: &mut syn::Stmt) {
        if self.failure.is_some() {
            return;
        }
        if let syn::Stmt::Macro(value) = node
            && Self::is_logging(&value.mac)
        {
            match self.try_logging(&mut value.mac, &value.attrs) {
                Ok(lowered) => {
                    let attrs = &value.attrs;
                    *node = parse_quote!(#(#attrs)* #lowered;);
                }
                Err(failure) => self.failure = Some(failure),
            }
        } else {
            visit_mut::visit_stmt_mut(self, node);
        }
    }

    /// A synchronous closure retains its own compiler-checked await boundary.
    fn visit_expr_closure_mut(&mut self, node: &mut syn::ExprClosure) {
        self.nested(node, &node.attrs, node.asyncness.is_some());
    }

    fn visit_item_fn_mut(&mut self, node: &mut syn::ItemFn) {
        self.nested(node, &node.attrs, node.sig.asyncness.is_some());
    }

    fn visit_impl_item_fn_mut(&mut self, node: &mut syn::ImplItemFn) {
        self.nested(node, &node.attrs, node.sig.asyncness.is_some());
    }

    fn visit_trait_item_fn_mut(&mut self, node: &mut syn::TraitItemFn) {
        self.nested(node, &node.attrs, node.sig.asyncness.is_some());
    }

    fn visit_macro_mut(&mut self, node: &mut syn::Macro) {
        if self.failure.is_none() {
            self.failure = self.try_macro(node).err();
        }
    }
}

enum Kind {
    Matches,
    MatchAssert,
    Vec,
    Expressions,
    Literal,
}

const STD: &[&str] = &["std"];
const CORE: &[&str] = &["core", "std"];
const ALLOC: &[&str] = &["std", "alloc"];
const ALL: &[&str] = &["core", "std", "alloc"];

impl Lower<'_> {
    pub(super) fn try_macro(&mut self, node: &mut syn::Macro) -> Result<(), Failure> {
        let Some(segment) = node.path.segments.last() else {
            return Err(Failure::new(node, Fiber::MacroAwait));
        };
        let name = &segment.ident;
        let (roots, kind) = match name.to_string().as_str() {
            "pin" => return Err(Failure::new(node, Fiber::Pin)),
            "matches" => (CORE, Kind::Matches),
            "assert_matches" | "debug_assert_matches" => (CORE, Kind::MatchAssert),
            "vec" => (ALLOC, Kind::Vec),
            "format" => (ALLOC, Kind::Expressions),
            "print" | "println" | "eprint" | "eprintln" | "dbg" => (STD, Kind::Expressions),
            "assert" | "assert_eq" | "assert_ne" | "debug_assert" | "debug_assert_eq"
            | "debug_assert_ne" | "panic" | "unreachable" | "todo" | "unimplemented"
            | "format_args" | "write" | "writeln" => (ALL, Kind::Expressions),
            "cfg" | "column" | "concat" | "env" | "file" | "line" | "module_path"
            | "option_env" | "stringify" => (ALL, Kind::Literal),
            _ => return Err(Failure::new(node, Fiber::MacroAwait)),
        };
        let Some(root) = Self::root(&node.path, roots) else {
            return Err(Failure::new(node, Fiber::MacroAwait));
        };
        let tokens = mem::take(&mut node.tokens);
        node.tokens = match kind {
            Kind::Literal => tokens,
            Kind::Expressions => {
                Expressions::lower(Self::parse(tokens, Fiber::Expressions)?, self)?
            }
            Kind::Matches => Matches::lower(Self::parse(tokens, Fiber::Matches)?, self)?,
            Kind::MatchAssert => MatchAssert::lower(Self::parse(tokens, Fiber::Matches)?, self)?,
            Kind::Vec => VecInput::lower(Self::parse(tokens, Fiber::Vec)?, self)?,
        };
        let root = syn::Ident::new(root, proc_macro2::Span::call_site());
        node.path = parse_quote!(::#root::#name);
        Ok(())
    }

    fn parse<T>(tokens: TokenStream, kind: Fiber) -> Result<T, Failure>
    where
        T: parse::Parse,
    {
        match syn::parse2(tokens) {
            Ok(input) => Ok(input),
            Err(source) => Err(Failure::Syntax { source, kind }),
        }
    }

    /// An unqualified invocation expands under its first admitted root.
    fn root<'a>(path: &syn::Path, roots: &[&'a str]) -> Option<&'a str> {
        if path.leading_colon.is_none() && path.segments.len() == 1 {
            return roots.first().copied();
        }
        if path.segments.len() == 2 {
            let prefix = path.segments.first()?.ident.to_string();
            for &root in roots {
                if root == prefix {
                    return Some(root);
                }
            }
        }
        None
    }

    fn is_listed(name: &syn::Ident, names: &[&str]) -> bool {
        names.iter().any(|entry| name == *entry)
    }

    fn is_logging(node: &syn::Macro) -> bool {
        node.path.segments.len() == 2
            && node.path.segments[0].ident == "tracing"
            && Self::is_listed(
                &node.path.segments[1].ident,
                &["trace", "debug", "info", "warn", "error"],
            )
    }
}
