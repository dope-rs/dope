use crate::app::{Spec, output::project::Project};
use proc_macro2::TokenStream;
use quote::quote;

pub(super) fn emit(
    spec: &Spec<'_>,
    view: &syn::Ident,
    step: &syn::Lifetime,
    clause: &mut syn::WhereClause,
) -> (TokenStream, TokenStream) {
    let core = &spec.core;
    let lifetime = spec.brand.lifetime();
    let vfield = &spec.brand.field;
    let vowner = &spec.brand.owner;
    let mut fields = TokenStream::new();
    let mut values = TokenStream::new();
    for owner in spec.owners.iter().filter(|owner| owner.control) {
        let name = owner.name;
        let inner = owner.inner;
        clause.predicates.push(syn::parse_quote! {
            #inner: #core::control::Project<#lifetime> + #step
        });
        let ty = quote!(<#inner as #core::control::Project<#lifetime>>::View<#step>);
        let child = quote! {
            // SAFETY: `__owner` is the projection of this exact field,
            // still pinned by the installed application root for `'d`.
            unsafe {
                <#inner as #core::control::raw::Project<#lifetime>>::child(#vowner)
            }
        };
        if owner.optional {
            fields.extend(quote!(pub #name: ::core::option::Option<#ty>,));
            values.extend(quote! {
                #name: {
                    let #vfield = #view.#name;
                    ::core::option::Option::as_pin_mut(#vfield).map(|#vowner| #child)
                },
            });
        } else {
            fields.extend(quote!(pub #name: #ty,));
            let field = Project::new(owner, spec).field(quote!(#view.#name), true);
            values.extend(quote! {
                #name: {
                    let #vowner = #field;
                    #child
                },
            });
        }
    }
    for state in &spec.states {
        let name = state.name;
        let ty = state.ty;
        clause.predicates.push(syn::parse_quote!(#ty: #step));
        fields.extend(quote!(pub #name: &#step mut #ty,));
        values.extend(quote!(#name: #view.#name,));
    }
    (fields, values)
}
