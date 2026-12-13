use std::mem;

use proc_macro2::TokenStream;
use syn::{parse, spanned::Spanned};

use crate::{Failure, failure::Fiber, fiber, tokens};

const NAMES: [&str; 2] = ["__dope_brand", "__DopeScope"];

struct Driver {
    life: syn::Lifetime,
    name: syn::Ident,
}

impl parse::Parse for Driver {
    fn parse(input: parse::ParseStream<'_>) -> syn::Result<Self> {
        let life = input.parse()?;
        let name = if input.peek(syn::Token![,]) {
            input.parse::<syn::Token![,]>()?;
            input.parse()?
        } else {
            syn::Ident::new("dope_fiber", proc_macro2::Span::call_site())
        };
        Ok(Self { life, name })
    }
}

struct Scope<'a> {
    driver: &'a Driver,
    brand: syn::Ident,
    ty: syn::Ident,
}

impl<'a> Scope<'a> {
    fn new(driver: &'a Driver, [brand, ty]: [syn::Ident; 2]) -> Self {
        Self { driver, brand, ty }
    }

    fn declare(&self) -> TokenStream {
        let ty = &self.ty;
        let name = &self.driver.name;
        quote::quote! {
            type #ty<'d> = #name::task::future::Scope<'d>;
        }
    }

    fn scoped(&self) -> TokenStream {
        let ty = &self.ty;
        let life = &self.driver.life;
        quote::quote!(<#ty<#life>>)
    }

    fn adapt(
        &self,
        mut body: syn::Block,
        output: &syn::ReturnType,
        binding: Option<(&syn::Ident, &syn::Pat)>,
    ) -> Result<TokenStream, Failure> {
        let token = &self.brand;
        let (grants, setup) = fiber::Lower::try_lower(token, &self.ty, &mut body)?;
        let count = grants.len();
        let ty = self.scoped();
        let stmts = &body.stmts;
        let code = match binding {
            Some((input, pattern)) => quote::quote!(match { #input } { #pattern => #body }),
            None => quote::quote!(#(#stmts)*),
        };
        Ok(quote::quote! {
            #ty::adapt::<#count, _, _>(async move |mut #token, [#(#grants),*]| #output {
                #setup
                #code
            })
        })
    }

    fn try_body(
        driver: &'a Driver,
        body: syn::ExprAsync,
        mut source: TokenStream,
    ) -> Result<TokenStream, Failure> {
        if body.capture.is_none() {
            return Err(Failure::new(&body.async_token, Fiber::Move));
        }
        let life = &driver.life;
        source.extend(quote::quote!(#life));
        let scope = Self::new(driver, tokens::idents(source, NAMES, []).0);
        let declare = scope.declare();
        let adapted = scope.adapt(body.block, &syn::ReturnType::Default, None)?;
        let attrs = body.attrs;
        Ok(quote::quote! {
            #declare
            #(#attrs)* #adapted
        })
    }

    fn closure(
        &self,
        business: syn::ExprClosure,
        input: &syn::Ident,
    ) -> Result<TokenStream, Failure> {
        if business.asyncness.is_none() {
            return Err(Failure::new(&business, Fiber::Body));
        }
        let pattern = &business.inputs[0];
        let (pattern, hint) = match pattern {
            syn::Pat::Type(typed) => {
                let ty = &typed.ty;
                (typed.pat.as_ref(), quote::quote!(: #ty))
            }
            _ => (pattern, TokenStream::new()),
        };
        let block = syn::Block {
            brace_token: Default::default(),
            stmts: vec![syn::Stmt::Expr(*business.body, None)],
        };
        let adapted = self.adapt(block, &business.output, Some((input, pattern)))?;
        let attrs = &business.attrs;
        let capture = business.capture;
        Ok(quote::quote!(#(#attrs)* #capture |#input #hint| #adapted))
    }
}

enum Head {
    Driver(Driver),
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
                let body = Scope::try_body(&driver, body, source)?;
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
                    _ => {
                        return Err(Failure::Rule {
                            span,
                            kind: Fiber::Body,
                        });
                    }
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
        let ([input], names) = tokens::idents(source, ["__dope_input"], NAMES);
        let scope = Scope::new(&driver, names);
        let declare = scope.declare();
        let ty = scope.scoped();
        let business = scope.closure(business, &input)?;
        let business = match context {
            Some(context) => quote::quote!(#ty::input(#context, #business)),
            None => business,
        };
        Ok(quote::quote!({ #declare #business }).into())
    }
}

fn run(
    provider: syn::Expr,
    business: syn::ExprClosure,
) -> Result<proc_macro::TokenStream, Failure> {
    let core = quote::quote!(dope::core);
    let source = quote::quote!(#provider #business);
    let setup = [
        "__node",
        "__native",
        "__storage",
        "__port",
        "__pending",
        "__dope_core",
        "__domains",
        "__seed",
    ];
    let (setup, execute) = if business.asyncness.is_some() {
        let (setup, [input, app, brand, ty]) = tokens::idents(
            source,
            setup,
            ["__dope_input", "__dope_app", NAMES[0], NAMES[1]],
        );
        let driver = syn::parse_quote!('_);
        let scope = Scope::new(&driver, [brand, ty]);
        let business = scope.closure(business, &input)?;
        let declare = scope.declare();
        let ty = scope.scoped();
        let execute = quote::quote! { |#app| {
            #declare
            let #input = #ty::call(#app.root_client(), #business);
            dope_fiber::session::Drive::drive(#app, (), #input)
        } };
        (setup, execute)
    } else {
        (
            tokens::idents(source, setup, []).0,
            quote::quote!(#business),
        )
    };
    let [node, native, storage, port, pending, context, domains, seed] = setup;
    Ok(quote::quote!({
        let (#node, #context, (#domains, #seed)) = #provider;
        let mut #storage = ::core::default::Default::default();
        let (#port, #pending) = #core::client::provider::Setup::prepare(
            #node, &mut #storage, #context.driver(), #seed,
        ).map_err(|cause| #core::topology::lending::Error::Build(
            #core::BranchError::Second(#core::client::provider::Build::Prepare(cause)),
        ))?;
        let #native = #core::client::provider::Bind::bind(
            &#port, (#pending, #domains), #context.driver(),
        ).map_err(|cause| #core::topology::lending::Error::Build(
            #core::BranchError::Second(#core::client::provider::Build::Native(cause)),
        ))?;
        #core::executor::session::OBSERVE.run(#context, #native, (), #execute)
            .map_err(#core::topology::lending::Error::Run)
    })
    .into())
}

pub(crate) fn attribute(
    attr: proc_macro::TokenStream,
    mut item: syn::Item,
) -> Result<proc_macro::TokenStream, Failure> {
    let driver: Driver = syn::parse(attr).map_err(|source| Failure::Syntax {
        source,
        kind: Fiber::Driver,
    })?;
    match &mut item {
        syn::Item::Fn(f) => lower(&driver, &f.attrs, &f.modifiers, &mut f.sig, &mut f.block)?,
        syn::Item::Impl(group) => {
            for member in &mut group.items {
                if let syn::ImplItem::Fn(f) = member
                    && f.sig.asyncness.is_some()
                {
                    lower(&driver, &f.attrs, &f.modifiers, &mut f.sig, &mut f.block)?;
                }
            }
        }
        _ => return Err(Failure::new(&item, Fiber::AsyncFn)),
    }
    Ok(quote::quote!(#item).into())
}

/// Moves complete arguments into the fiber before applying their patterns.
fn lower(
    driver: &Driver,
    attrs: &[syn::Attribute],
    mods: &syn::FnModifiers,
    sig: &mut syn::Signature,
    block: &mut syn::Block,
) -> Result<(), Failure> {
    use syn::{ReturnType, parse_quote};

    fiber::Lower::try_attrs(attrs)?;
    if let Some(modifier) = &mods.defaultness {
        return Err(Failure::new(modifier, Fiber::Modifier));
    }
    let source = quote::quote!(#sig #block);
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
        driver,
        syn::ExprAsync {
            attrs: Vec::new(),
            async_token: async_kw,
            capture: Some(Default::default()),
            modifiers: Default::default(),
            block: syn::Block {
                brace_token: block.brace_token,
                stmts: mem::take(&mut block.stmts),
            },
        },
        source,
    )?;
    let (arrow, output) = match mem::replace(&mut sig.output, ReturnType::Default) {
        ReturnType::Default => (Default::default(), parse_quote! { () }),
        ReturnType::Type(arrow, ty) => (arrow, *ty),
    };
    let Driver { life, name } = driver;
    sig.output = ReturnType::Type(
        arrow,
        Box::new(parse_quote! { impl #name::task::Fiber<#life, Output = #output> }),
    );
    block
        .stmts
        .push(syn::Stmt::Expr(syn::Expr::Verbatim(body), None));
    Ok(())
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
