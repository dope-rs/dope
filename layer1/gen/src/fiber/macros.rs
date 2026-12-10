use std::mem;

use proc_macro2::TokenStream;
use syn::{parse, spanned::Spanned};

use crate::{Failure, failure::Fiber, fiber, tokens};

const NAMES: [&str; 3] = ["__dope_brand", "__DopeScope", "__DopeBrand"];

struct Scope {
    driver: syn::Lifetime,
    brand: syn::Ident,
    id: syn::Ident,
    ty: syn::Ident,
}

impl Scope {
    fn new(driver: syn::Lifetime, [brand, id, ty]: [syn::Ident; 3]) -> Self {
        Self {
            driver,
            brand,
            id,
            ty,
        }
    }

    fn declare(&self) -> TokenStream {
        let Self { id, ty, .. } = self;
        quote::quote! {
            struct #id;
            type #ty<'d> = dope::core::executor::task::future::raw::Brand<'d, #id>;
        }
    }

    fn scoped(&self) -> TokenStream {
        let Self { driver, ty, .. } = self;
        quote::quote!(<#ty<#driver>>)
    }

    fn lower(&self, block: &mut syn::Block) -> Result<TokenStream, Failure> {
        fiber::Lower::try_lower(&self.brand, &self.ty, block)?;
        let ty = self.scoped();
        // SAFETY: the generated state machine exclusively owns this brand.
        Ok(quote::quote!(unsafe { #ty::scope() }))
    }

    fn adapt(&self, future: &syn::Ident) -> TokenStream {
        let ty = self.scoped();
        // SAFETY: only this scope's lowered state machine is admitted.
        quote::quote!(unsafe { #ty::adapt(#future) })
    }

    fn try_body(
        driver: syn::Lifetime,
        mut body: syn::ExprAsync,
        mut source: TokenStream,
    ) -> Result<TokenStream, Failure> {
        if body.capture.is_none() {
            return Err(Failure::new(&body.async_token, Fiber::Move));
        }
        source.extend(quote::quote!(#driver));
        let scope = Self::new(driver, tokens::idents(source, NAMES, []).0);
        let brand = &scope.brand;
        let declare = scope.declare();
        let init = scope.lower(&mut body.block)?;
        let adapted = scope.adapt(brand);
        Ok(quote::quote! {
            #declare
            let #brand = {
                let mut #brand = #init;
                #body
            };
            #adapted
        })
    }

    fn closure(&self, mut business: syn::ExprClosure) -> Result<syn::ExprClosure, Failure> {
        if business.asyncness.is_none() {
            return Err(Failure::new(&business, Fiber::Body));
        }
        let mut block = syn::Block {
            brace_token: Default::default(),
            stmts: vec![syn::Stmt::Expr(*business.body, None)],
        };
        let brand = &self.brand;
        let init = self.lower(&mut block)?;
        block
            .stmts
            .insert(0, syn::parse_quote!(let mut #brand = #init;));
        business.body = Box::new(syn::Expr::Block(syn::ExprBlock {
            attrs: Vec::new(),
            label: None,
            block,
        }));
        Ok(business)
    }
}

enum Head {
    Driver(syn::Lifetime),
    Provider(syn::Expr),
}

pub(crate) struct Call {
    head: Head,
    body: syn::Expr,
}

impl parse::Parse for Call {
    fn parse(input: parse::ParseStream<'_>) -> syn::Result<Self> {
        let head = if input.peek(syn::Lifetime) {
            Head::Driver(Fiber::Driver.read(input)?)
        } else {
            Head::Provider(Fiber::Body.read(input)?)
        };
        Fiber::Arrow.read::<syn::Token![=>]>(input)?;
        Ok(Self {
            head,
            body: Fiber::Body.read(input)?,
        })
    }
}

impl Call {
    pub(crate) fn try_expand(self) -> Result<proc_macro::TokenStream, Failure> {
        let (context, business) = match self.body {
            syn::Expr::Async(body) => {
                let Head::Driver(driver) = self.head else {
                    return Err(Failure::new(&body, Fiber::Driver));
                };
                fiber::Lower::try_attrs(&body.attrs)?;
                let source = quote::quote!(#body);
                let body = Scope::try_body(driver, body, source)?;
                return Ok(quote::quote!({ #body }).into());
            }
            syn::Expr::Closure(business) => (None, business),
            syn::Expr::Tuple(pair) => {
                fiber::Lower::try_attrs(&pair.attrs)?;
                let span = pair.span();
                let mut values = pair.elems.into_iter();
                match (values.next(), values.next(), values.next()) {
                    (Some(context), Some(syn::Expr::Closure(business)), None) => {
                        (Some(context), business)
                    }
                    _ => return Err(Failure::at(span, Fiber::Body)),
                }
            }
            body => return Err(Failure::new(&body, Fiber::Body)),
        };
        fiber::Lower::try_attrs(&business.attrs)?;
        if business.inputs.len() != 1 {
            return Err(Failure::new(&business, Fiber::Body));
        }
        let driver = match self.head {
            Head::Driver(driver) => driver,
            Head::Provider(provider) if context.is_none() => return run(provider, business),
            Head::Provider(provider) => return Err(Failure::new(&provider, Fiber::Driver)),
        };
        let source = quote::quote!(#context #business);
        let ([run, input], names) =
            tokens::idents(source, ["__dope_business", "__dope_input"], NAMES);
        let scope = Scope::new(driver, names);
        let declare = scope.declare();
        let ty = scope.scoped();
        let adapted = scope.adapt(&input);
        let business = scope.closure(business)?;
        let business = match context {
            Some(context) => quote::quote!(#ty::input(#context, #business)),
            None => quote::quote!(#business),
        };
        Ok(quote::quote!({
            #declare
            let #run = #business;
            move |#input| {
                let #input = #run(#input);
                #adapted
            }
        })
        .into())
    }
}

fn run(
    provider: syn::Expr,
    business: syn::ExprClosure,
) -> Result<proc_macro::TokenStream, Failure> {
    let core = quote::quote!(dope::core);
    let source = quote::quote!(#provider #business);
    let setup = [
        "__dope_provider",
        "__dope_finish",
        "__dope_place",
        "__dope_report",
        "__dope_native",
        "__dope_storage",
        "__dope_port",
        "__dope_pending",
        "__dope_core",
        "__dope_admitted",
    ];
    let (setup, execute) = if business.asyncness.is_some() {
        let (setup, [future, app, brand, id, ty]) = tokens::idents(
            source,
            setup,
            ["__dope_future", "__dope_app", NAMES[0], NAMES[1], NAMES[2]],
        );
        let scope = Scope::new(syn::parse_quote!('_), [brand, id, ty]);
        let business = scope.closure(business)?;
        let declare = scope.declare();
        let ty = scope.scoped();
        let adapted = scope.adapt(&future);
        let execute = quote::quote! { |#app| {
            #declare
            let #future = #ty::call(#app.root_client(), #business);
            #app.drive((), #adapted)
        } };
        (setup, execute)
    } else {
        (
            tokens::idents(source, setup, []).0,
            quote::quote!(#business),
        )
    };
    let [
        node,
        finish,
        place,
        report,
        native,
        storage,
        port,
        pending,
        context,
        admitted,
    ] = setup;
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
                            #core::executor::session::OBSERVE.run(#context, #native, (), #execute)
                                .map_err(#core::topology::lending::Error::Run)
                        },
                        #report,
                        move |report, result| #core::client::provider::Diagnostic::finish(report, result, #finish),
                    ),
                },
            }
        }).into())
}

/// Moves complete arguments into the fiber before applying their patterns.
pub(crate) fn attribute(
    attr: proc_macro::TokenStream,
    item: syn::ItemFn,
) -> Result<proc_macro::TokenStream, Failure> {
    use syn::{ReturnType, parse_quote};

    let driver: syn::Lifetime = syn::parse(attr).map_err(|source| Failure::Syntax {
        source,
        kind: Fiber::Driver.into(),
    })?;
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
                let name = capture(&argument.pat)
                    .ok_or_else(|| Failure::new(&argument.pat, Fiber::ArgumentCapture))?
                    .clone();
                let pattern = mem::replace(&mut argument.pat, Box::new(parse_quote!(#name @ _)));
                *block = parse_quote!({
                    match { #name } {
                        #pattern => #block,
                    }
                });
            }
        }
    }
    let body = Scope::try_body(
        driver.clone(),
        syn::ExprAsync {
            attrs: Vec::new(),
            async_token: async_kw,
            capture: Some(Default::default()),
            modifiers: Default::default(),
            block: *block,
        },
        source,
    )?;
    let (arrow, output) = match mem::replace(&mut sig.output, ReturnType::Default) {
        ReturnType::Default => (Default::default(), parse_quote! { () }),
        ReturnType::Type(arrow, ty) => (arrow, *ty),
    };
    sig.output = ReturnType::Type(
        arrow,
        Box::new(
            parse_quote! { impl dope::core::executor::task::Fiber<#driver, Output = #output> },
        ),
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
        syn::Pat::Or(pattern) => pattern.cases.iter().find_map(capture),
        syn::Pat::Paren(pattern) => capture(&pattern.pat),
        syn::Pat::Reference(pattern) => capture(&pattern.pat),
        syn::Pat::Slice(pattern) => pattern.elems.iter().find_map(capture),
        syn::Pat::Struct(pattern) => pattern.fields.iter().find_map(|field| capture(&field.pat)),
        syn::Pat::Tuple(pattern) => pattern.elems.iter().find_map(capture),
        syn::Pat::TupleStruct(pattern) => pattern.elems.iter().find_map(capture),
        syn::Pat::Type(pattern) => capture(&pattern.pat),
        _ => None,
    }
}
