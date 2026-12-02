use crate::{
    Failure,
    app::{
        Spec,
        output::{bounds, control::members},
    },
    failure::App,
};

pub(super) fn emit(
    spec: &Spec,
    module: &syn::Ident,
    helper: &syn::Ident,
    seal: &syn::Ident,
    root: &syn::Ident,
) -> Result<(proc_macro2::TokenStream, proc_macro2::TokenStream), Failure> {
    let name = &spec.name;
    let core = &spec.core;
    let lifetime = spec.brand.lifetime();
    let args = spec.generics.split_for_impl().1;
    let step = spec.brand.fresh("__coordinate_step");
    let mut generics = spec.brand.generics(&spec.generics);
    generics.params.insert(0, syn::parse_quote!(#step));
    generics
        .make_where_clause()
        .predicates
        .push(syn::parse_quote! { #lifetime: #step });
    generics
        .make_where_clause()
        .predicates
        .extend(members::iter(spec).map(|member| member.bound(core, lifetime, &step)));
    let params = &generics.params;
    let clause = &generics.where_clause;
    let (head, helper_args, _) = generics.split_for_impl();
    let fields = members::iter(spec).map(|member| member.declaration(core, lifetime, &step));

    let step_field = spec.coordinate.then(|| {
        quote::quote! {
            pub step: #core::control::Step<#step, #lifetime>,
        }
    });
    let mut declaration = quote::quote! {
        mod #seal {
            pub struct Seal<T>(::core::marker::PhantomData<fn(T) -> T>);

            pub(super) const fn new<T>() -> Seal<T> {
                Seal(::core::marker::PhantomData)
            }
        }

        pub struct #helper<#params> #clause {
            #(pub #fields,)*
            #step_field
            #root: #seal::Seal<#name #args>,
        }

    };

    if !spec.coordinate {
        let mut bound = spec.brand.generics(&bounds::lifecycle(spec));
        for owner in spec.owners.iter().filter(|owner| owner.is_control()) {
            let inner = owner.inner();
            bound
                .make_where_clause()
                .predicates
                .push(syn::parse_quote! {
                    #inner: #core::control::Control<#lifetime>
                });
        }
        let (control_head, _, control_clause) = bound.split_for_impl();
        let [owner, projection] = ["__app", "__projection"].map(|name| spec.brand.ident(name));
        let fields = members::iter(spec).map(|member| member.initializer(spec));
        declaration.extend(quote::quote! {
            // SAFETY: only the unchanged pinned owner projects its exact fields.
            unsafe impl #control_head #core::control::Control<#lifetime> for #name #args #control_clause {
                type View<#step> = #helper #helper_args
                where Self: #step, #lifetime: #step;

                unsafe fn root<#step>(#owner: ::core::pin::Pin<&#step mut Self>) -> Self::View<#step>
                where #lifetime: #step,
                {
                    let #projection = #owner.project();
                    #helper { #(#fields,)* #root: #seal::new() }
                }
            }
        });
        return Ok((quote::quote! {}, declaration));
    }

    declaration.extend(quote::quote! {
        impl #head #core::control::Fields<#step, #lifetime> for #name #args #clause {
            type View = #helper #helper_args;
        }
    });

    let core_path = syn::parse2::<syn::Path>(core.clone()).map_err(|source| Failure::Syntax {
        source,
        kind: App::CoordinateHeader.into(),
    })?;
    check_path(&core_path)?;
    let mut alias = generics.clone();
    alias.where_clause = None;
    for param in &mut alias.params {
        match param {
            syn::GenericParam::Lifetime(param) => {
                param.colon_token = None;
                param.bounds.clear();
            }
            syn::GenericParam::Type(param) => {
                param.colon_token = None;
                param.bounds.clear();
                param.default = None;
            }
            syn::GenericParam::Const(param) => {
                let syn::Type::Path(ty) = &param.ty else {
                    return Err(Failure::new(&param.ty, App::CoordinateHeader));
                };
                if ty.qself.is_some() {
                    return Err(Failure::new(&param.ty, App::CoordinateHeader));
                }
                check_path(&ty.path)?;
                param.default = None;
            }
        }
    }
    let alias_params = &alias.params;
    let alias = quote::quote! {
        mod #module {
            use super::*;

            pub(super) type Fields<#alias_params> =
                <super::#name #args as #core::control::Fields<#step, #lifetime>>::View;
        }
    };
    Ok((alias, declaration))
}

fn check_path(path: &syn::Path) -> Result<(), Failure> {
    if path
        .segments
        .iter()
        .any(|part| !matches!(part.arguments, syn::PathArguments::None))
        || path.leading_colon.is_none()
            && path.segments.first().is_some_and(|part| {
                part.ident == "self" || part.ident == "super" || part.ident == "Fields"
            })
    {
        return Err(Failure::new(path, App::CoordinateHeader));
    }
    Ok(())
}
