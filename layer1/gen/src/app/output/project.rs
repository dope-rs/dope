use proc_macro2::TokenStream;

use crate::app::{Owner, Spec};

pub(crate) struct Project<'a> {
    owner: &'a Owner,
    app: &'a Spec,
}

impl<'a> Project<'a> {
    pub(crate) const fn new(owner: &'a Owner, app: &'a Spec) -> Self {
        Self { owner, app }
    }

    pub(crate) fn exclusive(&self, keep: TokenStream, body: TokenStream) -> TokenStream {
        let brand = &self.app.brand;
        let (vapp, vfield, vowner) = (&brand.app, &brand.field, &brand.owner);
        let name = self.owner.name();
        if self.owner.is_optional() {
            quote::quote! {{
                let #vfield = #vapp.as_mut().project().#name;
                match ::core::option::Option::as_pin_mut(#vfield) {
                    ::core::option::Option::Some(#vowner) => { #body }
                    ::core::option::Option::None => { #keep }
                }
            }}
        } else {
            let field = self.field(quote::quote!(#vapp.as_mut().project().#name), true);
            quote::quote! {{
                let #vowner = #field;
                #body
            }}
        }
    }

    pub(crate) fn shared(&self, body: TokenStream) -> TokenStream {
        let brand = &self.app.brand;
        let (vapp, vfield, vowner) = (&brand.app, &brand.field, &brand.owner);
        let name = self.owner.name();
        if self.owner.is_optional() {
            quote::quote! {{
                let #vfield = #vapp.project_ref().#name;
                if let ::core::option::Option::Some(#vowner) =
                    ::core::option::Option::as_pin_ref(#vfield)
                {
                    #body
                }
            }}
        } else {
            let field = self.field(quote::quote!(#vapp.project_ref().#name), false);
            quote::quote! {{
                let #vowner = #field;
                #body
            }}
        }
    }

    pub(super) fn field(&self, source: TokenStream, mutable: bool) -> TokenStream {
        if !self.app.lending {
            return source;
        }
        let core = &self.app.core;
        if !self.owner.is_loan() {
            let root = &self.app.brand.app;
            return if mutable {
                quote::quote!(#core::topology::lending::Bound::tail_mut(#root.as_mut()))
            } else {
                quote::quote!(#core::topology::lending::Bound::tail(#root))
            };
        }
        let inner = self.owner.inner();
        let method = quote::format_ident!("{}", if mutable { "exclusive" } else { "shared" });
        quote::quote!(#core::topology::lending::Project::<#inner>::#method(#source))
    }
}
