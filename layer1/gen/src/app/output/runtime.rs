use proc_macro2::TokenStream;

use crate::app::{
    Spec,
    output::{bounds, dispatch::Dispatch, progress, project::Project},
};

pub(crate) fn generate(app: &Spec<'_>, park: Option<TokenStream>) -> TokenStream {
    let vapp = &app.brand.app;
    let [vtarget, vdriver, vroute, vturn] =
        ["__target", "__driver", "__route", "__turn"].map(|name| app.brand.ident(name));
    let name = &app.input.ident;
    let core = &app.core;
    let report = quote::quote!(#core::dope_sys::io::reactor::event::Report<Event =
        <#core::ring::Engine as #core::ring::Spec>::Reported
    >);
    let life = app.brand.lifetime();
    let args = app.input.generics.split_for_impl().1;
    let app_life = app.brand.fresh("__app");
    let driver = app.brand.fresh("__driver");
    let turn = app.brand.fresh("__turn");
    let issued = app.brand.fresh("__permit");
    let permit = &issued.ident;
    let bound = bounds::lifecycle(app, app.coordinate);
    let (head, _, clause) = bound.split_for_impl();
    let layout = bounds::layout(app);
    let (params, _, bounds) = layout.split_for_impl();
    let router = Dispatch::new(app);
    let scope = router.scope();
    let (members, dispatch) = router.generate(&report, &issued);
    let members = (!members.is_empty()).then(|| {
        quote::quote! { impl #head #name #args #clause { #members } }
    });
    let (wcall, wakes) = router.wakes(life, permit);
    let plan = match (app.coordinate, app.owners.as_slice()) {
        (false, [owner]) => {
            let inner = owner.inner;
            quote::quote!(<#inner as #core::executor::raw::Layout<#life>>::ParkPlan)
        }
        (_, []) => quote::quote!(()),
        _ => quote::quote!(#core::executor::raw::Flat),
    };
    let parks = if app.coordinate {
        quote::quote!(true)
    } else {
        let children = app.owners.iter().map(|owner| owner.inner);
        quote::quote!(false #( || <#children as #core::executor::raw::App<#life>>::PARK )*)
    };
    let progress = progress::generate(app);
    let park = park.map(|body| {
        quote::quote! {
            unsafe fn park<#app_life, #driver, #turn, #issued>(
                mut #vapp: ::core::pin::Pin<&#app_life mut Self>,
                #vturn: #core::driver::schedule::Turn<#turn, #life>,
                #vdriver: &#driver mut #core::driver::life::Lifecycle<#life, impl #report>,
                _: #core::executor::session::Permit<#issued, #life>,
            ) where
                Self: #issued,
                #life: #driver + #turn,
            {
                #body
            }
        }
    });
    let visit = traversal(app, &report, &issued);
    let stages = stages(app, &report, &issued);

    quote::quote! {
        #members

        impl #params #core::executor::raw::Layout<#life>
            for #name #args #bounds
        {
            type ParkPlan = #plan;
            type Scope = #scope;
        }

        /// SAFETY: each lifecycle operation visits all declared owners once,
        /// through the same pinned projections and presence in the declared lifecycle order.
        /// The root stays pinned through finish and retains each operation's authority.
        unsafe impl #head #core::executor::raw::App<#life>
            for #name #args #clause
        {
            type Access = ();

            #wakes

            #stages

            #dispatch

            #progress

            const PARK: ::core::primitive::bool = #parks;

            #park

            #visit

            /// # Safety
            /// The operation and selected route belong to this exact installed pinned root.
            unsafe fn activate<#app_life, #driver, #turn, #issued>(
                mut #vapp: ::core::pin::Pin<&#app_life mut Self>,
                #vtarget: #core::driver::route::Erased<#life, #core::driver::route::kind::Any>,
                mut #vturn: #core::driver::schedule::Turn<#turn, #life>,
                #vdriver: &#driver mut #core::driver::life::Lifecycle<#life, impl #report>,
                #permit: #core::executor::session::Permit<#issued, #life>,
            ) -> ::core::ops::ControlFlow<()>
            where
                Self: #issued,
                #life: #driver + #turn,
            {
                let #vroute = #vtarget.route();
                #wcall
                ::core::ops::ControlFlow::Continue(())
            }
        }
    }
}

fn stages(app: &Spec<'_>, report: &TokenStream, issued: &syn::Lifetime) -> TokenStream {
    let vapp = &app.brand.app;
    let life = app.brand.lifetime();
    let permit = &issued.ident;
    let core = &app.core;
    match app.owners.as_slice() {
        [] => return TokenStream::new(),
        [owner] => {
            let field = owner.name;
            let child = if owner.optional {
                quote::quote!(::core::option::Option::as_pin_mut(#vapp.project().#field))
            } else {
                quote::quote!(::core::option::Option::Some(#vapp.project().#field))
            };
            return quote::quote! {
                fn child<#issued>(#vapp: ::core::pin::Pin<&mut Self>) -> ::core::option::Option<
                    ::core::pin::Pin<&mut (impl #core::executor::raw::App<#life> + #issued)>
                > where Self: #issued {
                    #child
                }
            };
        }
        _ => {}
    }
    let [vdriver, vfinish, vinstall, vturn] =
        ["__driver", "__finish", "__install", "__turn"].map(|name| app.brand.ident(name));
    let recv = &app.brand.owner;
    let mut setup = TokenStream::new();
    let mut shutdown = TokenStream::new();
    let mut finish = TokenStream::new();
    let mut released = TokenStream::new();
    for (index, owner) in app.owners.iter().enumerate() {
        let inner = owner.inner;
        let child = quote::quote!(<#inner as #core::executor::raw::App<#life>>);
        let view = Project::new(owner, app);
        setup.extend(view.exclusive(
            TokenStream::new(),
            quote::quote! {
                #child::install(#recv, #vinstall.reborrow());
            },
        ));
        let stop = view.exclusive(
            TokenStream::new(),
            quote::quote! {
                #child::shutdown(#recv, #vturn.reborrow(), &mut *#vdriver, #permit);
            },
        );
        let end = view.exclusive(
            TokenStream::new(),
            quote::quote! {
                #child::finish(#recv, #vinstall.reborrow(), #vfinish);
            },
        );
        let release = view.exclusive(
            TokenStream::new(),
            quote::quote! {
                // SAFETY: this unchanged pinned field has the same ended-client authority.
                unsafe { #child::released(#recv) };
            },
        );
        if app.lending {
            if index != 0 {
                released.extend(release);
                finish = quote::quote! { #end #finish };
            }
            shutdown = quote::quote! { #stop #shutdown };
        } else {
            shutdown.extend(stop);
            finish.extend(end);
            released.extend(release);
        }
    }

    quote::quote! {
        unsafe fn released(
            mut #vapp: ::core::pin::Pin<&mut Self>,
        ) {
            #released
        }

        fn install(
            mut #vapp: ::core::pin::Pin<&mut Self>,
            mut #vinstall: #core::driver::life::Install<'_, #life>,
        ) {
            #setup
        }

        fn shutdown<#issued>(
            mut #vapp: ::core::pin::Pin<&mut Self>,
            mut #vturn: #core::driver::schedule::Turn<'_, #life>,
            #vdriver: &mut #core::driver::life::Lifecycle<#life, impl #report>,
            #permit: #core::executor::session::Permit<#issued, #life>,
        ) where Self: #issued {
            #shutdown
        }

        fn finish(
            mut #vapp: ::core::pin::Pin<&mut Self>,
            mut #vinstall: #core::driver::life::Install<'_, #life>,
            #vfinish: &mut #core::driver::life::finish::Finish<'_, #life, impl #report>,
        ) {
            #finish
        }
    }
}

fn traversal(app: &Spec<'_>, report: &TokenStream, issued: &syn::Lifetime) -> TokenStream {
    if !app.coordinate && app.owners.is_empty() {
        return TokenStream::new();
    }
    let root = &app.brand.app;
    let recv = &app.brand.owner;
    let [counts, sweep] = ["__counts", "__sweep"].map(|name| app.brand.ident(name));
    let core = &app.core;
    let life = app.brand.lifetime();
    let app_life = app.brand.fresh("__app");
    let driver = app.brand.fresh("__driver");
    let turn = app.brand.fresh("__turn");
    let mut census = TokenStream::new();
    let mut visit = TokenStream::new();
    if app.coordinate {
        census.extend(quote::quote!(#counts.coordinate()?;));
        visit.extend(quote::quote! {
            // SAFETY: this root owns the coordinate counted in the same census.
            unsafe { #sweep.park::<false, Self>(#root.as_mut()) };
        });
    }
    for owner in &app.owners {
        let inner = owner.inner;
        let child = quote::quote!(<#inner as #core::executor::raw::App<#life>>);
        let project = Project::new(owner, app);
        let count = project.shared(quote::quote!(#child::census(#recv, #counts)?;));
        census.extend(quote::quote!(if #child::PARK { #count }));
        let call = project.exclusive(
            TokenStream::new(),
            quote::quote! {
                // SAFETY: the census admitted this unchanged pinned child's presence.
                unsafe { #child::sweep(#recv, #sweep) };
            },
        );
        visit.extend(quote::quote!(if #child::PARK { #call }));
    }
    quote::quote! {
        fn census(
            #root: ::core::pin::Pin<&Self>,
            #counts: &mut #core::executor::raw::Census,
        ) -> ::core::result::Result<(), #core::o3::alloc::Overflow> {
            #census
            ::core::result::Result::Ok(())
        }

        unsafe fn sweep<#app_life, #driver, #turn, #issued>(
            mut #root: ::core::pin::Pin<&#app_life mut Self>,
            #sweep: &mut #core::driver::schedule::raw::Sweep<#driver, #turn, #issued, #life, impl #report>,
        ) where
            Self: #issued,
            #life: #driver + #turn,
        {
            #visit
        }
    }
}
