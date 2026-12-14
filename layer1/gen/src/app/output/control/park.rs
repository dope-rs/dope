use crate::app::Spec;

pub(super) fn emit(
    spec: &Spec<'_>,
    helper: &syn::Ident,
    vproj: &syn::Ident,
    values: &proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    let vapp = &spec.brand.app;
    let [vflow, vturn, vdriver, vstep] =
        ["__flow", "__turn", "__driver", "__step"].map(|name| spec.brand.ident(name));
    let core = &spec.core;

    quote::quote! {
        loop {
            let ::core::option::Option::Some(#vstep) = #vturn.next_step(#vdriver.context()) else {
                break;
            };
            let #vproj = #vapp.as_mut().project();
            let #vflow = Self::coordinate(#helper {
                step: #vstep,
                #values
            });
            if ::core::matches!(#vflow, #core::control::Flow::Idle) {
                break;
            }
        }
    }
}
