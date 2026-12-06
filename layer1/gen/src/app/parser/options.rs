use proc_macro2::{TokenStream, TokenTree};

use crate::{
    Failure,
    failure::{App, Setting},
    paths, tokens,
};

pub(super) fn parse(
    attrs: &mut [syn::Attribute],
) -> Result<(proc_macro2::TokenStream, Option<syn::Ident>, bool, bool), Failure> {
    let coord = coordinate(attrs)?;
    let mut attrs = attrs
        .iter_mut()
        .filter(|attr| attr.path().is_ident("dispatcher"));
    let Some(attr) = attrs.next() else {
        return Ok((paths::core(None), None, coord, false));
    };
    if let Some(extra) = attrs.next() {
        return Err(Failure::new(extra, App::Dispatcher));
    }
    let syn::Meta::List(list) = &mut attr.meta else {
        return Err(Failure::new(attr, App::DispatcherOptions));
    };
    if list.tokens.is_empty() {
        return Err(Failure::new(attr, App::DispatcherOptions));
    }

    let mut facade = None;
    let mut core = None;
    let mut driver = None;
    let mut lending = None;
    for value in tokens::values(list, App::DispatcherOptions.into())? {
        let name = &value.name;
        match name.to_string().as_str() {
            "crate" => set(&mut facade, value.value, name, Setting::Crate)?,
            "core" => set(&mut core, value.value, name, Setting::Core)?,
            "driver" => {
                let selected = lifetime(name, value.value.tokens)?;
                set(&mut driver, selected, name, Setting::Driver)?;
            }
            "lending" => {
                let Ok(selected) = syn::parse2::<syn::LitBool>(value.value.tokens) else {
                    return Err(Failure::new(name, App::DispatcherOptions));
                };
                set(&mut lending, selected.value, name, Setting::Lending)?;
            }
            _ => return Err(Failure::new(name, App::UnknownDispatcher)),
        }
    }

    let core = match (facade, core) {
        (Some(_), Some(core)) => return Err(Failure::at(core.span, App::FacadeMix)),
        (Some(facade), None) => paths::core(Some(facade.tokens)),
        (None, Some(core)) => core.tokens,
        (None, None) => paths::core(None),
    };
    Ok((core, driver, coord, lending.unwrap_or(false)))
}

fn coordinate(attrs: &[syn::Attribute]) -> Result<bool, Failure> {
    let mut attrs = attrs
        .iter()
        .filter(|attr| attr.path().is_ident("coordinate"));
    let Some(attr) = attrs.next() else {
        return Ok(false);
    };
    match &attr.meta {
        syn::Meta::Path(path) if path.is_ident("coordinate") => {}
        syn::Meta::Path(path) => return Err(Failure::new(path, App::Coordinate)),
        syn::Meta::List(list) => return Err(Failure::new(list, App::Coordinate)),
        syn::Meta::NameValue(value) => {
            return Err(Failure::new(value, App::Coordinate));
        }
    }
    if let Some(extra) = attrs.next() {
        return Err(Failure::new(extra, App::DuplicateCoordinate));
    }
    Ok(true)
}

fn lifetime(option: &syn::Ident, value: TokenStream) -> Result<syn::Ident, Failure> {
    let mut tokens = value.into_iter();
    let (Some(TokenTree::Punct(mark)), Some(TokenTree::Ident(name)), None) =
        (tokens.next(), tokens.next(), tokens.next())
    else {
        return Err(Failure::new(option, App::DispatcherOptions));
    };
    if mark.as_char() != '\'' {
        return Err(Failure::at(mark.span(), App::DispatcherOptions));
    }
    Ok(name)
}

fn set<T>(
    slot: &mut Option<T>,
    value: T,
    source: &syn::Ident,
    name: Setting,
) -> Result<(), Failure> {
    if slot.is_some() {
        return Err(Failure::new(source, App::Duplicate(name)));
    }
    *slot = Some(value);
    Ok(())
}
