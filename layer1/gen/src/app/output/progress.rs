use crate::app::{Spec, output::project::Project};

pub(crate) fn generate(app: &Spec) -> proc_macro2::TokenStream {
    let [root, view, waits, phase, clock, deadline] = [
        "__app",
        "__progress",
        "__waits",
        "__STOP",
        "__clock",
        "__deadline",
    ]
    .map(|name| app.brand.ident(name));
    let core = app.paths.core();
    let mf = app.paths.manifold();
    let exec = app.paths.runtime();
    let life = app.brand.lifetime();
    let mut deadlines = proc_macro2::TokenStream::new();
    for field in app.states.iter().filter(|field| field.is_scheduled()) {
        let name = field.name();
        let ty = field.ty();
        deadlines.extend(quote::quote! {
            if let ::core::option::Option::Some(#deadline) =
                <#ty as #mf::timing::Schedule<#life>>::deadline(&#root.get_ref().#name, #clock)
            {
                #waits.until(#deadline);
            }
        });
    }
    if app.owners.is_empty() && deadlines.is_empty() {
        return proc_macro2::TokenStream::new();
    }
    let scheduled = (!deadlines.is_empty()).then(|| {
        quote::quote! {
            if !#phase && let ::core::option::Option::Some(#waits) = #waits {
                let #clock = #view.clock();
                #deadlines
            }
        }
    });
    let mutable = (!app.owners.is_empty()).then(|| quote::quote!(mut));
    let owners = app.owners.iter().map(|owner| {
        let inner = owner.inner();
        let project = Project::new(owner, app);
        if owner.is_app() {
            project.shared(|recv| {
                quote::quote! {
                    <#inner as #exec::executor::raw::App<#life>>::progress::<#phase>(
                        #recv, #view, #waits.as_deref_mut(),
                    )?;
                }
            })
        } else {
            let manifold = quote::quote! { <#inner as #mf::app::dispatch::raw::Manifold<#life>> };
            project.shared(|recv| {
                quote::quote! {
                    #manifold::progress::<#phase>(#recv, #view, #waits.as_deref_mut())?;
                }
            })
        }
    });
    quote::quote! {
        fn progress<const #phase: ::core::primitive::bool>(
            #root: ::core::pin::Pin<&Self>,
            #view: #exec::executor::raw::Progress<'_, '_, #life>,
            #mutable #waits: ::core::option::Option<&mut #core::driver::schedule::Waits<#life>>,
        ) -> ::core::ops::ControlFlow<()> {
            #(#owners)*
            #scheduled
            ::core::ops::ControlFlow::Continue(())
        }
    }
}
