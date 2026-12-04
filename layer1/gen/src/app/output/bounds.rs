use crate::app::Spec;

pub(super) fn layout(app: &Spec) -> syn::Generics {
    let core = &app.core;
    let lifetime = app.brand.lifetime();
    let mut generics = app.generics.clone();
    for owner in &app.owners {
        let inner = owner.inner();
        generics
            .make_where_clause()
            .predicates
            .push(syn::parse_quote! { #inner: #core::executor::raw::Layout<#lifetime> });
    }
    generics
}

pub(super) fn lifecycle(app: &Spec) -> syn::Generics {
    let core = &app.core;
    let lifetime = app.brand.lifetime();
    let mut generics = app.generics.clone();
    for state in app.states.iter().filter(|field| field.is_scheduled()) {
        let ty = state.ty();
        generics
            .make_where_clause()
            .predicates
            .push(syn::parse_quote! { #ty: #core::driver::schedule::timing::Deadline<#lifetime> });
    }
    for owner in &app.owners {
        let inner = owner.inner();
        generics
            .make_where_clause()
            .predicates
            .push(syn::parse_quote! { #inner: #core::executor::raw::App<#lifetime> });
    }
    generics
}
