use proc_macro2::TokenStream;

use crate::app::{
    Owner, Spec,
    output::{bounds, control, dispatch::Dispatch, progress, project::Project},
};

pub(crate) fn generate(app: &Spec, ctl: &control::Control<'_>) -> proc_macro2::TokenStream {
    let [vtarget, vapp, vdriver, vfinish, vinstall, vroute, vturn] = [
        "__target",
        "__app",
        "__driver",
        "__finish",
        "__install",
        "__route",
        "__turn",
    ]
    .map(|name| app.brand.ident(name));
    let name = &app.name;
    let core = &app.core;
    let report = quote::quote!(#core::dope_sys::io::reactor::event::Report<Event =
        <#core::driver::retained::flight::Arena as #core::dope_sys::table::token::host::raw::Drain>::Reported
    >);
    let life = app.brand.lifetime();
    let args = app.generics.split_for_impl().1;
    let app_life = app.brand.fresh("__app");
    let driver = app.brand.fresh("__driver");
    let turn = app.brand.fresh("__turn");
    let bound = app.brand.generics(&bounds::lifecycle(app));
    let (head, _, clause) = bound.split_for_impl();
    let layout = app.brand.generics(&bounds::layout(app));
    let (params, _, bounds) = layout.split_for_impl();
    let router = Dispatch::new(app);
    let scope = router.scope();
    let (members, dispatch) = router.generate(&report);
    let members = (!members.is_empty()).then(|| {
        quote::quote! { impl #head #name #args #clause { #members } }
    });
    let (wcall, wake_set) = router.wakes(life);
    let plan = match (app.coordinate, app.owners.as_slice()) {
        (false, [owner]) => {
            let inner = owner.inner();
            quote::quote!(<#inner as #core::executor::raw::Layout<#life>>::ParkPlan)
        }
        (_, []) => quote::quote!(()),
        _ => quote::quote!(#core::executor::raw::Flat),
    };
    let parks = if app.coordinate {
        quote::quote!(true)
    } else {
        let children = app.owners.iter().map(Owner::inner);
        quote::quote!(false #( || <#children as #core::executor::raw::App<#life>>::PARK )*)
    };
    let progress = progress::generate(app);
    let park = match (app.coordinate, app.owners.as_slice()) {
        (true, _) => Some(ctl.park()),
        (false, [owner]) => {
            let inner = owner.inner();
            Some(Project::new(owner, app).map(TokenStream::new(), |recv| quote::quote! {
                // SAFETY: this unchanged pinned child shares the root's park authority.
                unsafe { <#inner as #core::executor::raw::App<#life>>::park(#recv, #vturn, #vdriver) };
            }))
        }
        _ => None,
    };
    let park = park.map(|body| {
        quote::quote! {
            unsafe fn park<#app_life, #driver, #turn>(
                mut #vapp: ::core::pin::Pin<&#app_life mut Self>,
                #vturn: #core::driver::schedule::Turn<#turn, #life>,
                #vdriver: &#driver mut #core::driver::life::Lifecycle<#life, impl #report>,
            ) where
                #life: #driver + #turn,
            {
                #body
            }
        }
    });
    let visit = traversal(app, &report);
    let mut setup = proc_macro2::TokenStream::new();
    let mut shutdown = proc_macro2::TokenStream::new();
    let mut finish = proc_macro2::TokenStream::new();
    let mut released = proc_macro2::TokenStream::new();
    for (index, owner) in app.owners.iter().enumerate() {
        let inner = owner.inner();
        let [install, stop, mut end] = lifecycle(app, owner);
        setup.extend(install);
        if app.lending {
            if index == 0 {
                let release = Project::new(owner, app).map(TokenStream::new(), |recv| {
                    quote::quote! {
                        // SAFETY: reverse finish traversal already destroyed this provider's dependents.
                        unsafe { <#inner as #core::executor::raw::App<#life>>::released(#recv) };
                    }
                });
                end = quote::quote! { #release #end };
            } else {
                let field = owner.name();
                end = quote::quote! {
                    #end
                    // SAFETY: native retirement ended every use of this dependent.
                    unsafe {
                        #core::topology::lending::raw::Project::release(
                            #vapp.as_mut().project().#field,
                        );
                    }
                };
            }
            shutdown = quote::quote! { #stop #shutdown };
            finish = quote::quote! { #end #finish };
        } else {
            shutdown.extend(stop);
            finish.extend(end);
        }
        if !(app.lending && index == 0) {
            released.extend(Project::new(owner, app).map(quote::quote! { () }, |recv| {
                quote::quote! {
                    // SAFETY: this unchanged pinned field has the same ended-client authority.
                    unsafe { <#inner as #core::executor::raw::App<#life>>::released(#recv) };
                }
            }));
        }
    }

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
            const WAKE_ROUTES: #core::driver::settings::Routes = #wake_set;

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

            #dispatch

            #progress

            const PARK: ::core::primitive::bool = #parks;

            #park

            #visit

            fn shutdown(
                mut #vapp: ::core::pin::Pin<&mut Self>,
                mut #vturn: #core::driver::schedule::Turn<'_, #life>,
                #vdriver: &mut #core::driver::life::Lifecycle<#life, impl #report>,
            ) {
                #shutdown
            }

            fn finish(
                mut #vapp: ::core::pin::Pin<&mut Self>,
                mut #vinstall: #core::driver::life::Install<'_, #life>,
                #vfinish: &mut #core::driver::life::finish::Finish<'_, #life, impl #report>,
            ) {
                #finish
            }

            /// # Safety
            /// The operation and selected route belong to this exact installed pinned root.
            unsafe fn activate<#app_life, #driver, #turn>(
                mut #vapp: ::core::pin::Pin<&#app_life mut Self>,
                #vtarget: #core::driver::route::Erased<#life, #core::driver::route::kind::Any>,
                mut #vturn: #core::driver::schedule::Turn<#turn, #life>,
                #vdriver: &#driver mut #core::driver::life::Lifecycle<#life, impl #report>,
            ) -> ::core::ops::ControlFlow<()>
            where
                #life: #driver + #turn,
            {
                let #vroute = #vtarget.route();
                #wcall
                ::core::ops::ControlFlow::Continue(())
            }
        }
    }
}

fn traversal(app: &Spec, report: &TokenStream) -> TokenStream {
    if !app.coordinate && app.owners.is_empty() {
        return TokenStream::new();
    }
    let [root, counts, sweep] = ["__app", "__counts", "__sweep"].map(|name| app.brand.ident(name));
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
            unsafe { #sweep.coordinate::<Self>(#root.as_mut()) };
        });
    }
    for owner in &app.owners {
        let inner = owner.inner();
        let child = quote::quote!(<#inner as #core::executor::raw::App<#life>>);
        let project = Project::new(owner, app);
        let count = project.shared(|recv| quote::quote!(#child::census(#recv, #counts)?;));
        census.extend(quote::quote!(if #child::PARK { #count }));
        let call = project.map(TokenStream::new(), |recv| {
            quote::quote! {
                // SAFETY: the census admitted this unchanged pinned child's presence.
                unsafe { #child::sweep(#recv, #sweep) };
            }
        });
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

        unsafe fn sweep<#app_life, #driver, #turn>(
            mut #root: ::core::pin::Pin<&#app_life mut Self>,
            #sweep: &mut #core::driver::schedule::raw::Sweep<#driver, #turn, #life, impl #report>,
        ) where
            #life: #driver + #turn,
        {
            #visit
        }
    }
}

fn lifecycle(app: &Spec, owner: &Owner) -> [proc_macro2::TokenStream; 3] {
    let [driver, finish, install, turn] =
        ["__driver", "__finish", "__install", "__turn"].map(|name| app.brand.ident(name));
    let core = &app.core;
    let life = app.brand.lifetime();
    let inner = owner.inner();
    let view = Project::new(owner, app);
    [
        view.map(TokenStream::new(), |recv| {
            quote::quote! {
                <#inner as #core::executor::raw::App<#life>>::install(#recv, #install.reborrow());
            }
        }),
        view.map(TokenStream::new(), |recv| {
            quote::quote! {
                <#inner as #core::executor::raw::App<#life>>::shutdown(
                    #recv, #turn.reborrow(), &mut *#driver,
                );
            }
        }),
        view.map(TokenStream::new(), |recv| {
            quote::quote! {
                <#inner as #core::executor::raw::App<#life>>::finish(
                    #recv, #install.reborrow(), #finish,
                );
            }
        }),
    ]
}
