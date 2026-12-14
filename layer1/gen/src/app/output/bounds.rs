use crate::app::Spec;

pub(super) fn layout(app: &Spec<'_>) -> syn::Generics {
    let core = &app.core;
    let lifetime = app.brand.lifetime();
    let mut generics = app.brand.generics(&app.input.generics);
    for owner in &app.owners {
        let inner = owner.inner;
        generics
            .make_where_clause()
            .predicates
            .push(syn::parse_quote! { #inner: #core::executor::raw::Layout<#lifetime> });
    }
    generics
}

pub(super) fn lifecycle(app: &Spec<'_>, project: bool) -> syn::Generics {
    let core = &app.core;
    let lifetime = app.brand.lifetime();
    let mut generics = app.brand.generics(&app.input.generics);
    for state in app.states.iter().filter(|field| field.scheduled) {
        let ty = state.ty;
        generics
            .make_where_clause()
            .predicates
            .push(syn::parse_quote! { #ty: #core::driver::schedule::timing::Deadline<#lifetime> });
    }
    for owner in &app.owners {
        let inner = owner.inner;
        let bounds = &mut generics.make_where_clause().predicates;
        if owner.loan {
            bounds.push(syn::parse_quote! { #inner: #core::topology::lending::Resume<#lifetime> });
        }
        if project && owner.control {
            bounds.push(syn::parse_quote! { #inner: #core::control::Project<#lifetime> });
        } else if !owner.loan {
            bounds.push(syn::parse_quote! { #inner: #core::executor::raw::App<#lifetime> });
        }
    }
    generics
}
