use crate::app::{Spec, output::control::members};

pub(super) fn emit(
    spec: &Spec,
    helper: &syn::Ident,
    seal: &syn::Ident,
    root: &syn::Ident,
) -> proc_macro2::TokenStream {
    let [vapp, vflow, vturn, vdriver, vproj, vstep] = [
        "__app",
        "__flow",
        "__turn",
        "__driver",
        "__projection",
        "__step",
    ]
    .map(|name| spec.brand.ident(name));
    let core = &spec.core;
    let fields = members::iter(spec).map(|member| member.initializer(spec));

    quote::quote! {
        loop {
            let ::core::option::Option::Some(#vstep) = #vturn.next_step(#vdriver.context()) else {
                break;
            };
            let #vproj = #vapp.as_mut().project();
            let #vflow = Self::coordinate(#helper {
                #(#fields,)*
                step: #vstep,
                #root: #seal::new(),
            });
            if ::core::matches!(#vflow, #core::control::Flow::Idle) {
                break;
            }
        }
    }
}
