use proc_macro2::TokenStream;

use crate::app::{Spec, output::project::Project};

pub(crate) struct Dispatch<'a> {
    application: &'a Spec,
}

impl<'a> Dispatch<'a> {
    pub(crate) fn new(app: &'a Spec) -> Self {
        Self { application: app }
    }

    pub(crate) fn scope(&self) -> TokenStream {
        let core = &self.application.core;
        let life = self.application.brand.lifetime();
        match self.application.owners.as_slice() {
            [] => quote::quote!(::core::convert::Infallible),
            [owner] => {
                let inner = owner.inner();
                quote::quote!(<#inner as #core::executor::raw::Layout<#life>>::Scope)
            }
            _ => quote::quote!(#core::driver::route::Route),
        }
    }

    pub(crate) fn generate(
        &self,
        report: &TokenStream,
        issued: &syn::Lifetime,
    ) -> (TokenStream, TokenStream) {
        let app = self.application;
        let core = &app.core;
        let life = app.brand.lifetime();
        let routes = quote::quote!(#core::driver::settings::Routes);
        if app.owners.is_empty() {
            return (
                TokenStream::new(),
                quote::quote!(const ROUTES: #routes = #routes::EMPTY;),
            );
        }
        let root = &app.brand.app;
        let recv = &app.brand.owner;
        let permit = &issued.ident;
        let [event, route, turn, driver, needs, set, span] = [
            "__event", "__route", "__turn", "__driver", "__needs", "__set", "__span",
        ]
        .map(|name| app.brand.ident(name));
        let mut admit = TokenStream::new();
        for owner in &app.owners {
            let inner = owner.inner();
            admit.extend(Project::new(owner, app).shared(quote::quote! {
                <#inner as #core::executor::raw::App<#life>>::admit(#recv, #needs)?;
            }));
        }
        let mut members = TokenStream::new();
        let mut present = TokenStream::new();
        let mut calls = TokenStream::new();
        let (declared, dispatch) = match app.owners.as_slice() {
            [] => (quote::quote!(#routes::EMPTY), quote::quote!(#routes::EMPTY)),
            [owner] => {
                let inner = owner.inner();
                let child = quote::quote!(<#inner as #core::executor::raw::App<#life>>);
                let project = Project::new(owner, app);
                let call = quote::quote!(#child::has_receiver(#recv, #route));
                if owner.is_optional() {
                    present.extend(project.shared(quote::quote!(return #call;)));
                    present.extend(quote::quote!(false));
                } else {
                    present.extend(project.shared(call));
                }
                calls.extend(project.exclusive(
                    quote::quote!(::core::ops::ControlFlow::Break(#event)),
                    quote::quote!(#child::dispatch(#recv, #event, #turn, #driver, #permit)),
                ));
                (
                    quote::quote!(#child::ROUTES),
                    quote::quote!(#child::DISPATCH_ROUTES),
                )
            }
            _ => {
                let keys: Vec<_> = (0..app.owners.len())
                    .map(|index| app.brand.ident(&format!("__DOPE_DISPATCH_{index}")))
                    .collect();
                let mut declared = quote::quote!(#routes::EMPTY);
                let mut dispatch = quote::quote!(#routes::EMPTY);
                calls.extend(quote::quote!(let #route = #event.route();));
                for (index, (owner, key)) in app.owners.iter().zip(&keys).enumerate() {
                    let inner = owner.inner();
                    let child = quote::quote!(<#inner as #core::executor::raw::App<#life>>);
                    let scope =
                        quote::quote!(<#inner as #core::executor::raw::Layout<#life>>::Scope);
                    let fixed = quote::quote! {
                        ::core::matches!(
                            <#scope as #core::driver::route::Selection>::FIXED,
                            ::core::option::Option::Some(_),
                        )
                    };
                    let project = Project::new(owner, app);
                    let later = keys.get(index + 1);
                    let suffix = later.map(|next| quote::quote!(.join(Self::#next.2)));
                    members.extend(quote::quote! {
                        const #key: (#routes, ::core::option::Option<#core::driver::settings::RouteSpan>, #routes) = {
                            let #set = #child::ROUTES.intersection(#child::DISPATCH_ROUTES);
                            (#set, #set.span(), #set #suffix)
                        };
                    });
                    declared.extend(quote::quote!(.join(#child::ROUTES)));
                    dispatch.extend(quote::quote!(.join(Self::#key.0)));
                    let contains = quote::quote! {
                        match Self::#key.1 {
                            ::core::option::Option::Some(#span) => #span.has_route(#route),
                            ::core::option::Option::None => Self::#key.0.has_route(#route),
                        }
                    };
                    let receiver = project.shared(quote::quote! {
                        if #fixed || #child::has_receiver(#recv, #route) {
                            return true;
                        }
                    });
                    present.extend(quote::quote!(if #contains { #receiver }));
                    let deliver = quote::quote! {
                        return match #child::dispatch(#recv, #event, #turn, #driver, #permit) {
                            ::core::ops::ControlFlow::Continue(()) =>
                                ::core::ops::ControlFlow::Continue(()),
                            ::core::ops::ControlFlow::Break(#event) =>
                                ::core::ops::ControlFlow::Break(#event.dispatch()),
                        };
                    };
                    let send = if let Some(next) = later {
                        quote::quote! {
                            let #set = const { Self::#key.0.intersection(Self::#next.2) };
                            if #fixed || ::core::matches!(#set, #routes::EMPTY)
                                || !#set.has_route(#route)
                                || #child::has_receiver(#recv.as_ref(), #route)
                            {
                                #deliver
                            }
                            #event.dispatch()
                        }
                    } else {
                        deliver
                    };
                    let send = project.exclusive(quote::quote!(#event.dispatch()), send);
                    calls.extend(quote::quote! {
                        if #fixed || #contains {
                            #event = match #event.scoped::<#scope>() {
                                ::core::result::Result::Ok(#event) => #send,
                                ::core::result::Result::Err(#event) => #event,
                            };
                        }
                    });
                }
                present.extend(quote::quote!(false));
                calls.extend(quote::quote!(::core::ops::ControlFlow::Break(#event)));
                (declared, dispatch)
            }
        };
        let event_lt = app.brand.fresh("__event");
        let mutable = (app.owners.len() > 1).then(|| quote::quote!(mut));
        let body = quote::quote! {
            const ROUTES: #routes = #declared;
            const DISPATCH_ROUTES: #routes = #dispatch;

            fn admit(
                #root: ::core::pin::Pin<&Self>,
                #needs: &mut #core::driver::settings::claim::Needs,
            ) -> ::core::result::Result<(), #core::driver::settings::errors::Claim> {
                #admit
                ::core::result::Result::Ok(())
            }

            fn has_receiver(
                #root: ::core::pin::Pin<&Self>, #route: #core::driver::route::Route,
            ) -> bool {
                #present
            }

            fn dispatch<#event_lt, #issued>(
                mut #root: ::core::pin::Pin<&mut Self>,
                #mutable #event: #core::io::event::Dispatch<#event_lt, #life, Self::Scope>,
                #turn: #core::driver::schedule::Turn<'_, #life>,
                #driver: &mut #core::driver::life::Lifecycle<#life, impl #report>,
                #permit: #core::executor::session::Permit<#issued, #life>,
            ) -> ::core::ops::ControlFlow<#core::io::event::Dispatch<#event_lt, #life, Self::Scope>>
            where Self: #issued {
                #calls
            }
        };
        (members, body)
    }

    pub(crate) fn wakes(
        &self,
        life: &syn::Lifetime,
        permit: &syn::Ident,
    ) -> (TokenStream, TokenStream) {
        let [vtarget, vroute, vturn, vdriver] = ["__target", "__route", "__turn", "__driver"]
            .map(|name| self.application.brand.ident(name));
        let app = self.application;
        let core = &app.core;
        let recv = &app.brand.owner;
        let mut calls = TokenStream::new();
        let mut joins = TokenStream::new();
        let mut watchdog = quote::quote!(false);
        for owner in &app.owners {
            let inner = owner.inner();
            let child = quote::quote! { <#inner as #core::executor::raw::App<#life>> };
            let routes = quote::quote! { #child::WAKE_ROUTES };
            let call = Project::new(owner, app).exclusive(
                quote::quote! { ::core::ops::ControlFlow::Continue(()) },
                quote::quote! {
                    /// SAFETY: the selected route, pinned child, and activation
                    /// operation belong to this exact receiver root.
                    unsafe {
                        #child::activate(
                            #recv, #vtarget, #vturn.reborrow(), &mut *#vdriver, #permit,
                        )
                    }
                },
            );
            calls.extend(quote::quote! {
                if #routes.has_route(#vroute) && (#call).is_break() {
                    return ::core::ops::ControlFlow::Break(());
                }
            });
            joins.extend(quote::quote! { .join(#routes) });
            watchdog.extend(quote::quote!(|| #child::WATCHDOG));
        }
        (
            calls,
            quote::quote! {
                const WAKE_ROUTES: #core::driver::settings::Routes =
                    #core::driver::settings::Routes::EMPTY #joins;
                const WATCHDOG: ::core::primitive::bool = #watchdog;
            },
        )
    }
}
