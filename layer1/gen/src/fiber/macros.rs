use std::mem;

use proc_macro2::{Spacing, Span, TokenStream, TokenTree};
use syn::{parse, spanned::Spanned};

use crate::{
    Failure,
    failure::{self, Fiber},
    fiber, paths,
};

struct Config {
    driver: syn::Lifetime,
    abi: TokenStream,
}

impl Config {
    fn try_body(
        &self,
        mut body: syn::ExprAsync,
        source: &TokenStream,
    ) -> Result<TokenStream, Failure> {
        if body.capture.is_none() {
            return Err(Failure::new(&body.async_token, Fiber::Move));
        }
        let Self { driver, abi } = self;
        let brand_ty = quote::quote!(#abi::future::raw::Brand);
        let source = quote::quote!(#source #abi #driver);
        let brand = crate::tokens::ident(&source, "__dope_brand");
        let scope = crate::tokens::ident(&source, "__DopeScope");
        fiber::Lower::try_lower(&brand, &brand_ty, &mut body.block)?;
        Ok(quote::quote! {
            struct #scope;
            /// # Safety
            /// The brand remains affine inside this generated state machine.
            unsafe fn #brand<'scope>() -> #brand_ty<'scope, #scope> {
                // SAFETY: the caller retains the brand in this machine.
                unsafe { #brand_ty::scope() }
            }
            let #brand = {
                // SAFETY: this brand stays in the single state machine below.
                let mut #brand = unsafe { #brand::<#driver>() };
                #body
            };
            // SAFETY: the body awaits only this brand and retains no waker.
            unsafe { #abi::future::raw::FiberAdapter::<#driver, #scope, _>::new(#brand) }
        })
    }

    fn closure(
        &self,
        mut business: syn::ExprClosure,
        source: &TokenStream,
    ) -> Result<(TokenStream, syn::ExprClosure, syn::Ident), Failure> {
        fiber::Lower::try_attrs(&business.attrs)?;
        if business.asyncness.is_none() {
            return Err(Failure::new(&business, Fiber::Body));
        }
        let Self { driver, abi } = self;
        let brand_ty = quote::quote!(#abi::future::raw::Brand);
        let brand = crate::tokens::ident(source, "__dope_brand");
        let scope = crate::tokens::ident(source, "__DopeScope");
        let original = business.body;
        let mut block = syn::parse_quote!({ #original });
        fiber::Lower::try_lower(&brand, &brand_ty, &mut block)?;
        block.stmts.insert(
            0,
            syn::parse_quote!(
                // SAFETY: this brand stays affine in this generated machine.
                let mut #brand = unsafe { #brand::<#driver>() };
            ),
        );
        business.body = Box::new(syn::Expr::Block(syn::ExprBlock {
            attrs: Vec::new(),
            label: None,
            block,
        }));
        let decl = quote::quote! {
            struct #scope;
            /// # Safety
            /// Keep the brand affine in this generated machine.
            unsafe fn #brand<'scope>() -> #brand_ty<'scope, #scope> {
                // SAFETY: the only caller retains this brand in its machine.
                unsafe { #brand_ty::scope() }
            }
        };
        Ok((decl, business, scope))
    }

    fn parse(tokens: TokenStream) -> Result<Self, Failure> {
        let mut driver = TokenStream::new();
        let mut input = tokens.into_iter();
        while let Some(token) = input.next() {
            match token {
                TokenTree::Punct(comma) if comma.as_char() == ',' => {
                    let facade = Self::facade(comma.span(), input.collect())?;
                    return Self::build(driver, Some(facade));
                }
                token => driver.extend([token]),
            }
        }
        Self::build(driver, None)
    }

    fn build(driver: TokenStream, facade: Option<TokenStream>) -> Result<Self, Failure> {
        let driver = syn::parse2(driver).map_err(|source| Failure::Syntax {
            source,
            kind: failure::Kind::Fiber(Fiber::Driver),
        })?;
        let abi = paths::fiber(facade);
        Ok(Self { driver, abi })
    }

    fn facade(comma: Span, tokens: TokenStream) -> Result<TokenStream, Failure> {
        let mut input = tokens.into_iter();
        let name = match input.next() {
            Some(TokenTree::Ident(name)) => name,
            Some(token) => return Err(Failure::at(token.span(), Fiber::Facade)),
            None => return Err(Failure::at(comma, Fiber::Facade)),
        };
        if name != "crate" {
            return Err(Failure::at(name.span(), Fiber::Facade));
        }
        let equal = match input.next() {
            Some(TokenTree::Punct(equal)) => equal,
            Some(token) => return Err(Failure::at(token.span(), Fiber::Facade)),
            None => return Err(Failure::at(name.span(), Fiber::Facade)),
        };
        if equal.as_char() != '=' {
            return Err(Failure::at(equal.span(), Fiber::Facade));
        }
        let path = syn::parse2::<syn::Path>(input.collect()).map_err(|source| Failure::Syntax {
            source,
            kind: failure::Kind::Fiber(Fiber::Facade),
        })?;
        Ok(quote::quote!(#path))
    }
}

enum Mode {
    Block(Config, syn::ExprAsync),
    Closure(Config, syn::ExprClosure, Option<syn::Expr>),
    Run(Entry),
}

struct Entry {
    provider: syn::Expr,
    business: syn::ExprClosure,
}

pub(crate) struct Macro(Result<Mode, Failure>);

impl parse::Parse for Macro {
    fn parse(input: parse::ParseStream<'_>) -> syn::Result<Self> {
        let tokens = input.parse()?;
        Ok(Self(Self::from_tokens(tokens)))
    }
}

pub(crate) struct Args(Result<Config, Failure>);

impl parse::Parse for Args {
    fn parse(input: parse::ParseStream<'_>) -> syn::Result<Self> {
        let tokens = input.parse()?;
        Ok(Self(Config::parse(tokens)))
    }
}

impl Macro {
    fn from_tokens(tokens: TokenStream) -> Result<Mode, Failure> {
        let mut config = TokenStream::new();
        let mut end = Span::call_site();
        let mut input = tokens.into_iter();
        while let Some(token) = input.next() {
            end = token.span();
            match token {
                TokenTree::Punct(equal)
                    if equal.as_char() == '=' && equal.spacing() == Spacing::Joint =>
                {
                    match input.next() {
                        Some(TokenTree::Punct(greater)) if greater.as_char() == '>' => {
                            let body: syn::Expr =
                                syn::parse2(input.collect()).map_err(|source| Failure::Syntax {
                                    source,
                                    kind: failure::Kind::Fiber(Fiber::Body),
                                })?;
                            return match body {
                                syn::Expr::Async(body) => {
                                    Ok(Mode::Block(Config::parse(config)?, body))
                                }
                                syn::Expr::Closure(business) => {
                                    if matches!(config.clone().into_iter().next(),
                                        Some(TokenTree::Punct(mark)) if mark.as_char() == '\'')
                                    {
                                        Ok(Mode::Closure(Config::parse(config)?, business, None))
                                    } else {
                                        Entry::parse(config, business).map(Mode::Run)
                                    }
                                }
                                syn::Expr::Tuple(pair) => {
                                    fiber::Lower::try_attrs(&pair.attrs)?;
                                    let span = pair.span();
                                    let mut values = pair.elems.into_iter();
                                    match (values.next(), values.next(), values.next()) {
                                        (
                                            Some(context),
                                            Some(syn::Expr::Closure(business)),
                                            None,
                                        ) => Ok(Mode::Closure(
                                            Config::parse(config)?,
                                            business,
                                            Some(context),
                                        )),
                                        _ => Err(Failure::at(span, Fiber::Body)),
                                    }
                                }
                                body => Err(Failure::new(&body, Fiber::Body)),
                            };
                        }
                        Some(token) => {
                            end = token.span();
                            config.extend([TokenTree::Punct(equal), token]);
                        }
                        None => return Err(Failure::at(end, Fiber::Arrow)),
                    }
                }
                token => config.extend([token]),
            }
        }
        Err(Failure::at(end, Fiber::Arrow))
    }

    pub(crate) fn try_expand(self) -> Result<proc_macro::TokenStream, Failure> {
        match self.0? {
            Mode::Block(config, body) => {
                let source = quote::quote!(#body);
                let body = config.try_body(body, &source)?;
                Ok(quote::quote!({ #body }).into())
            }
            Mode::Closure(config, business, context) => {
                let source = quote::quote!(#context #business);
                if business.inputs.len() != 1 {
                    return Err(Failure::new(&business, Fiber::Body));
                }
                let run = crate::tokens::ident(&source, "__dope_business");
                let input = crate::tokens::ident(&source, "__dope_input");
                let (decl, business, scope) = config.closure(business, &source)?;
                let Config { driver, abi } = config;
                let business = match context {
                    Some(context) => quote::quote!(
                        #abi::future::raw::FiberAdapter::<#driver, #scope, _>::input(#context, #business)
                    ),
                    None => quote::quote!(#business),
                };
                Ok(quote::quote!({
                    #decl
                    let #run = #business;
                    move |#input| unsafe {
                        #abi::future::raw::FiberAdapter::<#driver, #scope, _>::new(#run(#input))
                    }
                })
                .into())
            }
            Mode::Run(entry) => entry.expand(),
        }
    }
}

impl Entry {
    fn parse(tokens: TokenStream, business: syn::ExprClosure) -> Result<Self, Failure> {
        fiber::Lower::try_attrs(&business.attrs)?;
        if business.inputs.len() != 1 {
            return Err(Failure::new(&business, Fiber::Body));
        }
        let provider = syn::parse2(tokens).map_err(|source| Failure::Syntax {
            source,
            kind: failure::Kind::Fiber(Fiber::Body),
        })?;
        Ok(Self { provider, business })
    }

    fn expand(self) -> Result<proc_macro::TokenStream, Failure> {
        let Self { provider, business } = self;
        let source = quote::quote!(#provider #business);
        let core = paths::core(None);
        let config = Config {
            driver: syn::parse_quote!('_),
            abi: paths::fiber(None),
        };
        let node = crate::tokens::ident(&source, "__dope_provider");
        let finish = crate::tokens::ident(&source, "__dope_finish");
        let place = crate::tokens::ident(&source, "__dope_place");
        let report = crate::tokens::ident(&source, "__dope_report");
        let run = crate::tokens::ident(&source, "__dope_business");
        let future = crate::tokens::ident(&source, "__dope_future");
        let result = crate::tokens::ident(&source, "__dope_result");
        let app = crate::tokens::ident(&source, "__dope_app");
        let native = crate::tokens::ident(&source, "__dope_native");
        let storage = crate::tokens::ident(&source, "__dope_storage");
        let port = crate::tokens::ident(&source, "__dope_port");
        let pending = crate::tokens::ident(&source, "__dope_pending");
        let context = crate::tokens::ident(&source, "__dope_core");
        let admitted = crate::tokens::ident(&source, "__dope_admitted");
        let execute = if business.asyncness.is_some() {
            let (decl, business, scope) = config.closure(business, &source)?;
            let abi = config.abi;
            quote::quote! { |#app| {
                #decl
                let #run = #business;
                let #future = #run(#app.root_client());
                // SAFETY: this machine awaits only its affine brand and retains no waker.
                let #future = unsafe {
                    #abi::future::raw::FiberAdapter::<'_, #scope, _>::new(#future)
                };
                #app.drive(#future)
            } }
        } else {
            quote::quote!(#business)
        };
        Ok(quote::quote!({
            let (#node, #report, #finish) = #provider;
            let mut #place = #core::driver::life::domain::Place::default();
            match #core::client::provider::Setup::config(&#node) {
                Err(cause) => {
                    ::core::mem::drop(#node);
                    #finish(#report, Err(#core::client::provider::Diagnostic::build(
                        &#core::BranchError::First(cause),
                    )))
                }
                Ok(#admitted) => match #core::executor::Build::try_build((), #admitted, &mut #place) {
                    Err(cause) => {
                        ::core::mem::drop(#node);
                        #finish(#report, Err(#core::client::provider::Diagnostic::create(&cause)))
                    }
                    Ok(generation) => generation.observe(
                        (),
                        #node,
                        |#node, _, #context| {
                            let mut #storage = ::core::default::Default::default();
                            let (#port, #pending) = #core::client::provider::Setup::prepare(
                                #node, &mut #storage, &mut #context.driver(),
                            ).map_err(|cause| #core::topology::lending::Error::Build(
                                #core::BranchError::Second(#core::client::provider::Build::Prepare(cause)),
                            ))?;
                            let #native = #core::client::provider::Bind::bind(
                                &#port, #pending, &mut #context.driver(),
                            ).map_err(|cause| #core::topology::lending::Error::Build(
                                #core::BranchError::Second(#core::client::provider::Build::Native(cause)),
                            ))?;
                            #core::executor::session::Observed::run(#context, #native, #execute)
                                .map_err(#core::topology::lending::Error::Run)
                        },
                        #report,
                        |#report, #result| #core::client::provider::finish(#report, #result, #finish),
                    ),
                },
            }
        }).into())
    }
}

pub(crate) struct Attribute {
    config: Result<Config, Failure>,
    item: syn::ItemFn,
}

impl Attribute {
    pub(crate) fn new(args: Args, item: syn::ItemFn) -> Self {
        Self {
            config: args.0,
            item,
        }
    }

    /// Moves complete arguments into the fiber before applying their patterns.
    pub(crate) fn try_expand(self) -> Result<proc_macro::TokenStream, Failure> {
        use syn::{ReturnType, parse_quote};

        let Self { config, item } = self;
        let config = config?;
        let source = quote::quote!(#item);
        let syn::ItemFn {
            attrs,
            vis,
            modifiers: mods,
            mut sig,
            mut block,
        } = item;
        fiber::Lower::try_attrs(&attrs)?;
        if let Some(modifier) = &mods.defaultness {
            return Err(Failure::new(modifier, Fiber::Modifier));
        }
        let async_kw = match sig.asyncness.take() {
            Some(mark) => mark,
            None => return Err(Failure::new(&sig.fn_token, Fiber::AsyncFn)),
        };
        for argument in sig.inputs.iter_mut().rev() {
            match argument {
                syn::FnArg::Receiver(_) => {
                    block.stmts.insert(0, parse_quote!(let _ = &self;));
                }
                syn::FnArg::Typed(argument) => {
                    let name = Self::capture(&argument.pat)
                        .ok_or_else(|| Failure::new(&argument.pat, Fiber::ArgumentCapture))?
                        .clone();
                    let pattern =
                        mem::replace(&mut argument.pat, Box::new(parse_quote!(#name @ _)));
                    *block = parse_quote!({
                        match { #name } {
                            #pattern => #block,
                        }
                    });
                }
            }
        }
        let body = config.try_body(
            syn::ExprAsync {
                attrs: Vec::new(),
                async_token: async_kw,
                capture: Some(Default::default()),
                modifiers: Default::default(),
                block: *block,
            },
            &source,
        )?;
        let (arrow, output) = match mem::replace(&mut sig.output, ReturnType::Default) {
            ReturnType::Default => (Default::default(), parse_quote! { () }),
            ReturnType::Type(arrow, ty) => (arrow, *ty),
        };
        let Config { driver, abi } = config;
        sig.output = ReturnType::Type(
            arrow,
            Box::new(parse_quote! { impl #abi::Fiber<#driver, Output = #output> }),
        );
        let outer = attrs
            .iter()
            .filter(|attr| matches!(attr.style, syn::AttrStyle::Outer));
        let inner = attrs
            .iter()
            .filter(|attr| matches!(attr.style, syn::AttrStyle::Inner(_)));
        Ok(quote::quote! {
            #(#outer)* #vis #sig { #(#inner)* #body }
        }
        .into())
    }

    fn capture(pattern: &syn::Pat) -> Option<&syn::Ident> {
        match pattern {
            syn::Pat::Ident(binding) => Some(&binding.ident),
            syn::Pat::Or(pattern) => pattern.cases.iter().find_map(Self::capture),
            syn::Pat::Paren(pattern) => Self::capture(&pattern.pat),
            syn::Pat::Reference(pattern) => Self::capture(&pattern.pat),
            syn::Pat::Slice(pattern) => pattern.elems.iter().find_map(Self::capture),
            syn::Pat::Struct(pattern) => pattern
                .fields
                .iter()
                .find_map(|field| Self::capture(&field.pat)),
            syn::Pat::Tuple(pattern) => pattern.elems.iter().find_map(Self::capture),
            syn::Pat::TupleStruct(pattern) => pattern.elems.iter().find_map(Self::capture),
            syn::Pat::Type(pattern) => Self::capture(&pattern.pat),
            _ => None,
        }
    }
}
