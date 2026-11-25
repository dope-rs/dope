use proc_macro2::TokenStream;

use crate::app::{Owner, Spec, output::project::Project};

pub(crate) struct Dispatch<'a> {
    application: &'a Spec,
}

impl<'a> Dispatch<'a> {
    pub(crate) fn new(app: &'a Spec) -> Self {
        Self { application: app }
    }

    pub(crate) fn generate(&self) -> (TokenStream, TokenStream) {
        let app = self.application;
        let core = app.paths.core();
        let exec = app.paths.runtime();
        let life = app.brand.lifetime();
        let routes = quote::quote! { #core::driver::settings::Routes };
        let [vapp, vevent, vroute, vturn, vdriver, vneeds, vset, vspan] = [
            "__app", "__event", "__route", "__turn", "__driver", "__needs", "__set", "__span",
        ]
        .map(|name| app.brand.ident(name));
        let keys: Vec<_> = (0..app.owners.len())
            .map(|index| app.brand.ident(&format!("__DOPE_DISPATCH_{index}")))
            .collect();
        let Some(first) = keys.first() else {
            return (
                TokenStream::new(),
                quote::quote! { const ROUTES: #routes = #routes::EMPTY; },
            );
        };
        let mut registered = quote::quote! { #routes::EMPTY };
        let mut admit = TokenStream::new();
        let mut members = TokenStream::new();
        let mut present = TokenStream::new();
        let mut dispatch = TokenStream::new();
        for (index, (owner, key)) in app.owners.iter().zip(&keys).enumerate() {
            let inner = owner.inner();
            let name = owner.name();
            let project = Project::new(owner, app);
            let contains = quote::quote! {
                match Self::#key.1 {
                    ::core::option::Option::Some(#vspan) => #vspan.has_route(#vroute),
                    ::core::option::Option::None => Self::#key.0.has_route(#vroute),
                }
            };
            let later = keys.get(index + 1);
            let (registration, domain, installed) = if owner.is_app() {
                let child = quote::quote! { <#inner as #exec::executor::raw::App<#life>> };
                admit.extend(
                    project.shared(|recv| quote::quote! { #child::admit(#recv, #vneeds)?; }),
                );
                let send = project.map(TokenStream::new(), |recv| {
                    let deliver = quote::quote! { return #child::dispatch(#recv, #vevent, #vturn, #vdriver); };
                    let Some(next) = later else { return deliver };
                    quote::quote! {
                        let #vset = const { Self::#key.0.intersection(Self::#next.2) };
                        if ::core::matches!(#vset, #routes::EMPTY) || !#vset.has_route(#vroute)
                            || #child::has_dispatch_owner(#recv.as_ref(), #vroute)
                        {
                            #deliver
                        }
                    }
                });
                dispatch.extend(quote::quote! { if #contains { #send } });
                let installed = project.shared(|recv| {
                    quote::quote! {
                        if #child::has_dispatch_owner(#recv, #vroute) { return true; }
                    }
                });
                (
                    quote::quote! { #child::ROUTES },
                    quote::quote! { #child::ROUTES.intersection(#child::DISPATCH_ROUTES) },
                    installed,
                )
            } else {
                let mf = app.paths.manifold();
                let manifold =
                    quote::quote! { <#inner as #mf::app::dispatch::raw::Manifold<#life>> };
                let capability = quote::quote! {
                    <#manifold::Dispatch as #mf::app::dispatch::event::Set<#life, #inner, #manifold::Route>>
                };
                let registration = quote::quote! { #routes::singleton::<#manifold::Route>() };
                let include = quote::quote! {
                    *#vneeds = #vneeds.include(#core::driver::settings::claim::Claim::new(#registration))?;
                };
                let (include, installed) = if owner.is_optional() {
                    let has = quote::quote! { #vapp.project_ref().#name.is_some() };
                    (
                        quote::quote! { if #has { #include } },
                        quote::quote! { if #has { return true; } },
                    )
                } else {
                    (include, quote::quote! { return true; })
                };
                admit.extend(include);
                let send = project.map(quote::quote! { #vevent.into_dispatch() }, |recv| {
                    quote::quote! { return #capability::call(#recv, #vevent, #vturn, #vdriver); }
                });
                dispatch.extend(quote::quote! {
                    let #vevent = match #vevent.scoped::<#capability::Scope>() {
                        ::core::result::Result::Ok(#vevent) => #send,
                        ::core::result::Result::Err(#vevent) => #vevent,
                    };
                });
                let active = quote::quote! {
                    match <#capability::Scope as #core::driver::route::Selection>::FIXED {
                        ::core::option::Option::Some(_) => #registration,
                        ::core::option::Option::None => #routes::EMPTY,
                    }
                };
                (registration, active, installed)
            };
            registered.extend(quote::quote! { .join(#registration) });
            let suffix = later.map(|next| quote::quote! { .join(Self::#next.2) });
            members.extend(quote::quote! {
                const #key: (#routes, ::core::option::Option<#core::driver::settings::RouteSpan>, #routes) = {
                    let #vset = #domain;
                    (#vset, #vset.span(), #vset #suffix)
                };
            });
            present.extend(quote::quote! { if #contains { #installed } });
        }
        let check_presence = app.owners.iter().any(|owner| owner.is_app() || owner.is_optional()).then(|| {
            quote::quote! {
                fn has_dispatch_owner(#vapp: ::core::pin::Pin<&Self>, #vroute: #core::driver::route::Route) -> bool {
                    #present
                    false
                }
            }
        });
        let route = app
            .owners
            .iter()
            .any(Owner::is_app)
            .then(|| quote::quote! { let #vroute = #vevent.route(); });
        let event = app.brand.fresh("__event");
        let dispatch = quote::quote! {
            const ROUTES: #routes = #registered;
            const DISPATCH_ROUTES: #routes = Self::#first.2;

            fn admit(
                #vapp: ::core::pin::Pin<&Self>,
                #vneeds: &mut #core::driver::settings::claim::Needs,
            ) -> ::core::result::Result<(), #core::driver::settings::errors::Claim> {
                #admit
                ::core::result::Result::Ok(())
            }

            #check_presence

            fn dispatch<#event>(
                mut #vapp: ::core::pin::Pin<&mut Self>, #vevent: #exec::executor::raw::Dispatch<#event, #life>,
                #vturn: #core::driver::schedule::Turn<'_, #life>,
                #vdriver: #core::driver::Context<'_, #life>,
            ) -> ::core::ops::ControlFlow<#exec::executor::raw::Occupied<#event, #life>> {
                #route
                #dispatch
                ::core::ops::ControlFlow::Break(#vevent.into_event())
            }
        };
        (members, dispatch)
    }

    pub(crate) fn wakes(
        &self,
        life: &syn::Lifetime,
    ) -> (proc_macro2::TokenStream, proc_macro2::TokenStream) {
        let [vact, vcall, vplan, vroute] = ["__activate", "__call", "__plan", "__route"]
            .map(|name| self.application.brand.ident(name));
        let app = self.application;
        let core = app.paths.core();
        let mf = app.paths.manifold();
        let exec = app.paths.runtime();
        let mut calls = proc_macro2::TokenStream::new();
        let mut joins = proc_macro2::TokenStream::new();
        for owner in &app.owners {
            let inner = owner.inner();
            let view = Project::new(owner, app);
            let (routes, call) = if owner.is_app() {
                let child = quote::quote! { <#inner as #exec::executor::raw::App<#life>> };
                let call = view.map(quote::quote! { false }, |recv| {
                    quote::quote! {
                        /// SAFETY: the selected route, pinned child, and activation
                        /// operation belong to this exact installed root.
                        unsafe { #child::activate(#recv, #vact.reborrow()) }
                    }
                });
                (quote::quote! { #child::WAKE_ROUTES }, call)
            } else {
                let wakes = quote::quote! {
                    <<#inner as #mf::app::dispatch::raw::Manifold<#life>>::Activate as
                        #mf::app::dispatch::raw::Wakes<
                            #life,
                            #inner,
                            <#inner as #mf::app::dispatch::raw::Manifold<#life>>::Route,
                        >>
                };
                let call = view.map(quote::quote! { false }, |recv| {
                    quote::quote! {
                        let #vcall = #exec::executor::raw::Call::new(
                            #recv,
                            #vplan,
                            #vact.reborrow(),
                        );
                        /// SAFETY: `__plan` came from `select` on a route present
                        /// in `ROUTES`, and the call retains the same pinned root
                        /// and activation operation.
                        unsafe { #wakes::call(#vcall) };
                        true
                    }
                });
                (
                    quote::quote! { #wakes::ROUTES },
                    quote::quote! {{
                        if let ::core::option::Option::Some(#vplan) = #wakes::select() {
                            #call
                        } else {
                            false
                        }
                    }},
                )
            };
            calls.extend(quote::quote! {
                if #routes.has_route(#vroute) && #call {
                    return true;
                }
            });
            joins.extend(quote::quote! { .join(#routes) });
        }
        (
            calls,
            quote::quote! { #core::driver::settings::Routes::EMPTY #joins },
        )
    }

    pub(crate) fn park_plan(
        &self,
    ) -> (
        proc_macro2::TokenStream,
        proc_macro2::TokenStream,
        proc_macro2::TokenStream,
    ) {
        let [vpark, vplan] = ["__park", "__plan"].map(|name| self.application.brand.ident(name));
        let app = self.application;
        let exec = app.paths.runtime();
        let life = app.brand.lifetime();
        let mut types = Vec::new();
        let mut values = Vec::new();
        let mut cursors = proc_macro2::TokenStream::new();
        for (name, count) in self.cursors() {
            if count > 1 {
                let field = syn::Index::from(types.len());
                let method = quote::format_ident!("{name}_cursor");
                let local = self.application.brand.ident(&format!("__{name}_cursor"));
                types.push(quote::quote! { #exec::executor::raw::Cursor<#count> });
                values.push(quote::quote! { #exec::executor::raw::Cursor::INITIAL });
                let mut start = quote::quote! { #vpark.#method(&mut #vplan.#field) };
                if name == "coord" {
                    start = quote::quote! {
                        if <Self as #exec::executor::raw::App<#life>>::COORDS <= 1 {
                            #exec::executor::raw::Cursor::<#count>::INITIAL
                        } else {
                            #start
                        }
                    };
                }
                cursors.extend(quote::quote! {
                    let #local = #start;
                });
            }
        }
        for owner in app.owners.iter().filter(|owner| owner.is_app()) {
            let inner = owner.inner();
            types.push(quote::quote! {
                <#inner as #exec::executor::raw::Layout<#life>>::ParkPlan
            });
            values.push(quote::quote! {
                <#inner as #exec::executor::raw::App<#life>>::select_park()
            });
        }
        if self.cache().is_some() {
            let count = app.owners.len() + usize::from(app.coordinate);
            types.push(quote::quote! { #exec::executor::raw::Weights<#count> });
            values.push(quote::quote! { #exec::executor::raw::Weights::ZERO });
        }
        (
            quote::quote! { (#(#types,)*) },
            quote::quote! { (#(#values,)*) },
            cursors,
        )
    }

    fn cursors(&self) -> [(&str, usize); 3] {
        let app = self.application;
        let count = app.owners.len();
        [
            ("app", count),
            ("maint", count),
            ("coord", count + usize::from(app.coordinate)),
        ]
    }

    fn cursor_count(&self) -> usize {
        self.cursors()
            .iter()
            .filter(|(_, count)| *count > 1)
            .count()
    }

    fn cache(&self) -> Option<syn::Index> {
        let app = self.application;
        if app.owners.len() + usize::from(app.coordinate) <= 1
            || !app
                .owners
                .iter()
                .any(|owner| owner.is_optional() || owner.is_app())
        {
            return None;
        }
        let cursors = self.cursor_count();
        let children = app.owners.iter().filter(|owner| owner.is_app()).count();
        Some(syn::Index::from(cursors + children))
    }

    pub(crate) fn coords(&self) -> (proc_macro2::TokenStream, proc_macro2::TokenStream) {
        let [vplan, vweights] =
            ["__plan", "__weights"].map(|name| self.application.brand.ident(name));
        let exec = self.application.paths.runtime();
        let weights = self.weights();
        let upper = weights.iter().map(|(upper, _)| upper);
        let live = weights.iter().map(|(_, live)| live);
        let measure = match self.cache() {
            Some(field) => quote::quote! {
                let #vweights = [#(#live,)*];
                #vplan.#field.prepare(#vweights)
            },
            None => quote::quote! {
                #exec::executor::raw::Count::sum([#(#live,)*])
            },
        };
        (
            quote::quote! { 0usize #(.saturating_add(#upper))* },
            measure,
        )
    }

    pub(crate) fn shares(&self) -> proc_macro2::TokenStream {
        let [vpark, vplan, vweights] =
            ["__park", "__plan", "__weights"].map(|name| self.application.brand.ident(name));
        let weights = self.weights();
        if weights.len() <= 1 {
            return quote::quote! {};
        }
        let app = self.application;
        let exec = app.paths.runtime();
        let life = app.brand.lifetime();
        let upper = weights.iter().map(|(upper, _)| upper);
        let values = match self.cache() {
            Some(field) => quote::quote! {
                if <Self as #exec::executor::raw::App<#life>>::COORDS
                    <= #vpark.coord_left()
                {
                    [#(#upper,)*]
                } else {
                    #vplan.#field.values()
                }
            },
            None => quote::quote! { [#(#upper,)*] },
        };
        let mut suffix = proc_macro2::TokenStream::new();
        let mut next = quote::quote! { 0usize };
        for index in (1..weights.len()).rev() {
            let local = self.application.brand.ident(&format!("__coord_{index}"));
            suffix.extend(quote::quote! {
                let #local = #vweights[#index] + #next;
            });
            next = quote::quote! { #local };
        }
        quote::quote! {
            let #vweights = #values;
            #suffix
        }
    }

    fn weights(&self) -> Vec<(proc_macro2::TokenStream, proc_macro2::TokenStream)> {
        let [vplan, vweight] =
            ["__plan", "__weight"].map(|name| self.application.brand.ident(name));
        let app = self.application;
        let exec = app.paths.runtime();
        let mf = app.paths.manifold();
        let life = app.brand.lifetime();
        let mut weights = Vec::new();
        if app.coordinate {
            weights.push((quote::quote! { 1usize }, quote::quote! { 1usize }));
        }
        let mut plan = self.cursor_count();
        for owner in &app.owners {
            let inner = owner.inner();
            let (upper, visit) = if owner.is_app() {
                let parks = quote::quote! {
                    <#inner as #exec::executor::raw::App<#life>>
                };
                let field = syn::Index::from(plan);
                plan += 1;
                let visit = Project::new(owner, self.application).shared(|recv| {
                    quote::quote! {
                        if #parks::PARK {
                            #vweight = #parks::prepare_park(#recv, &mut #vplan.#field)?.get();
                        }
                    }
                });
                (quote::quote! { #parks::COORDS }, visit)
            } else {
                let manifold = quote::quote! {
                    <#inner as #mf::app::dispatch::raw::Manifold<#life>>
                };
                let visit = Project::new(owner, self.application).shared(|_| {
                    quote::quote! { #vweight = #manifold::COORDS; }
                });
                (quote::quote! { #manifold::COORDS }, visit)
            };
            weights.push((
                upper,
                quote::quote! {{
                    let mut #vweight = 0usize;
                    #visit
                    #vweight
                }},
            ));
        }
        weights
    }

    pub(crate) fn ticks(&self) -> Vec<proc_macro2::TokenStream> {
        let [vappcur, vcoord, vmaint, vpark, vweights] = [
            "__app_cursor",
            "__coord_cursor",
            "__maint_cursor",
            "__park",
            "__weights",
        ]
        .map(|name| self.application.brand.ident(name));
        let app = self.application;
        let exec = app.paths.runtime();
        let life = app.brand.lifetime();
        let count = app.owners.len();
        let mut plan = self.cursor_count();
        app.owners
            .iter()
            .enumerate()
            .map(|(index, owner)| {
                let peers = count - index;
                let field = syn::Index::from(plan);
                plan += usize::from(owner.is_app());
                let visit = Project::new(owner, app).map(quote::quote! {}, |recv| {
                    let body = self.tick(owner, recv, &field);
                    if peers == 1 {
                        return quote::quote! {{
                            let #vpark = #vpark.reborrow();
                            #body
                        }};
                    }
                    let coord = index + usize::from(app.coordinate);
                    let rest = app.brand.ident(&format!("__coord_{}", coord + 1));
                    let held = app.brand.ident("__park_share");
                    quote::quote! {{
                        let #held = #vpark.share::<#peers>(
                            [
                                #vappcur.rank::<#index>(),
                                #vmaint.rank::<#index>(),
                                #vcoord.rank::<#coord>(),
                            ],
                            [#vweights[#coord], #rest],
                        );
                        let #vpark = #vpark.reborrow();
                        #body
                    }}
                });
                if owner.is_app() {
                    let inner = owner.inner();
                    quote::quote! { if <#inner as #exec::executor::raw::App<#life>>::PARK { #visit } }
                } else {
                    visit
                }
            })
            .collect()
    }

    fn tick(
        &self,
        owner: &Owner,
        recv: proc_macro2::TokenStream,
        plan: &syn::Index,
    ) -> proc_macro2::TokenStream {
        let [vctx, vdriver, vpark, vplan, vroot, vturn] = [
            "__context",
            "__driver",
            "__park",
            "__plan",
            "__root",
            "__turn",
        ]
        .map(|name| self.application.brand.ident(name));
        let app = self.application;
        let mf = app.paths.manifold();
        let exec = app.paths.runtime();
        let life = app.brand.lifetime();
        let inner = owner.inner();
        if owner.is_app() {
            quote::quote! {
                /// SAFETY: preparation retained this selected child's plan,
                /// and the projection and authority belong to the same installed root.
                unsafe {
                    <#inner as #exec::executor::raw::App<#life>>::park(#recv, &mut #vplan.#plan, #vpark)
                }
            }
        } else {
            quote::quote! {
                let (#vturn, #vdriver) = #vpark.into_parts();
                let mut #vroot =
                    #mf::app::dispatch::raw::Context::<
                        #mf::app::dispatch::raw::Retained,
                    >::new(#vdriver);
                let mut #vctx = #vroot.narrow::<<#inner as
                    #mf::app::dispatch::raw::Manifold<#life>>::PrePark>();
                /// SAFETY: the enclosing dispatcher installed this
                /// pinned owner, and `__recv` projects that same field.
                unsafe {
                    #mf::app::dispatch::raw::Manifold::pre_park(
                        #recv,
                        #vturn,
                        &mut #vctx,
                    )
                };
            }
        }
    }
}
