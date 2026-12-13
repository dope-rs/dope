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
    helper: &syn::Ident,
    seal: &syn::Ident,
    root: &syn::Ident,
    project: bool,
    view: &syn::Ident,
    values: &proc_macro2::TokenStream,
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
    let params = generics.params.iter();
    let clause = &generics.where_clause;
    let (head, typeargs, _) = generics.split_for_impl();
    let fields = members::iter(spec).map(|member| member.declaration(core, lifetime, &step));

    let mut mode = None;
    let coord = spec.coordinate.then(|| {
        let ty = quote::quote!(#core::control::Step<#step, #lifetime>);
        if project {
            let phase = spec.brand.ident("__Step");
            mode = Some(quote::quote!(#phase = #ty));
            quote::quote!(pub step: #phase,)
        } else {
            quote::quote!(pub step: #ty,)
        }
    });
    let mut decl = quote::quote! {
        mod #seal {
            pub struct Seal<T>(::core::marker::PhantomData<fn(T) -> T>);

            pub(super) const fn new<T>() -> Seal<T> {
                Seal(::core::marker::PhantomData)
            }
        }

        pub struct #helper<#(#params,)* #mode> #clause {
            #(pub #fields,)*
            #coord
            #root: #seal::Seal<#name #args>,
        }

    };

    if project {
        let bound = bounds::lifecycle(spec, true);
        let (impls, _, bounds) = bound.split_for_impl();
        let owner = &spec.brand.app;
        let (types, idle) = if spec.coordinate {
            let names = generics.params.iter().map(|param| match param {
                syn::GenericParam::Lifetime(p) => quote::ToTokens::to_token_stream(&p.lifetime),
                syn::GenericParam::Type(p) => quote::ToTokens::to_token_stream(&p.ident),
                syn::GenericParam::Const(p) => quote::ToTokens::to_token_stream(&p.ident),
            });
            (quote::quote!(<#(#names,)* ()>), quote::quote!(step: (),))
        } else {
            (quote::quote!(#typeargs), quote::quote!())
        };
        decl.extend(quote::quote! {
            impl #impls #core::control::Project<#lifetime> for #name #args #bounds {
                type View<#step> = #helper #types
                where Self: #step, #lifetime: #step;

                fn project<#step>(#owner: #core::control::Loan<#step, #lifetime, Self>) -> Self::View<#step>
                where #lifetime: #step,
                {
                    // SAFETY: only the unchanged pinned owner projects its exact fields.
                    let #view = unsafe { #core::control::raw::Project::root(#owner) }.project();
                    #helper { #idle #values }
                }
            }
        });
    }
    if !spec.coordinate {
        return Ok((quote::quote! {}, decl));
    }

    decl.extend(quote::quote! {
        impl #head #core::control::Fields<#step, #lifetime> for #name #args #clause {
            type View = #helper #typeargs;
        }
    });

    let path = syn::parse2::<syn::Path>(core.clone()).map_err(|source| Failure::Syntax {
        source,
        kind: App::CoordinateHeader.into(),
    })?;
    check_path(&path)?;
    for param in &mut generics.params {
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
    let module = module(name);
    let declargs = &generics.params;
    let alias = quote::quote! {
        mod #module {
            use super::*;

            pub(super) type Fields<#declargs> =
                <super::#name #args as #core::control::Fields<#step, #lifetime>>::View;
        }
    };
    Ok((alias, decl))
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

fn module(name: &syn::Ident) -> syn::Ident {
    let source = name.to_string();
    let mut chars = source.chars().peekable();
    let mut snake = String::with_capacity(source.len() + 6);
    let mut previous: Option<char> = None;
    while let Some(current) = chars.next() {
        if current.is_uppercase()
            && (previous.is_some_and(|value| value.is_lowercase() || value.is_numeric())
                || previous.is_some_and(char::is_uppercase)
                    && chars.peek().copied().is_some_and(char::is_lowercase))
        {
            snake.push('_');
        }
        snake.extend(current.to_lowercase());
        previous = Some(current);
    }
    quote::format_ident!("{}_coord", snake)
}
