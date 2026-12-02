mod package;

pub(crate) fn core(facade: Option<proc_macro2::TokenStream>) -> proc_macro2::TokenStream {
    package::Package::Dope.root(facade).core()
}

pub(crate) fn fiber(facade: Option<proc_macro2::TokenStream>) -> proc_macro2::TokenStream {
    package::Package::Fiber.root(facade).task()
}
