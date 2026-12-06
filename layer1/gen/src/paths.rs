use proc_macro2::TokenStream;
use quote::quote;

pub(crate) fn core(facade: Option<TokenStream>) -> TokenStream {
    let root = facade.unwrap_or_else(|| quote!(::dope));
    quote!(#root::core)
}
