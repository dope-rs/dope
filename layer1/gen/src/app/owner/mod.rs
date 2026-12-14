mod form;

use proc_macro2::TokenTree;

use crate::{Failure, failure::App};

fn options(list: &syn::MetaList) -> Result<(bool, bool), Failure> {
    let mut tokens = list.tokens.clone().into_iter();
    let (mut optional, mut control) = (false, false);
    while let Some(token) = tokens.next() {
        let TokenTree::Ident(path) = token else {
            return Err(Failure::at(token.span(), App::UnknownOwner));
        };
        match tokens.next() {
            None => {}
            Some(TokenTree::Punct(mark)) if mark.as_char() == ',' => {}
            Some(token) => return Err(Failure::at(token.span(), App::UnknownOwner)),
        }
        if path == "optional" {
            if optional {
                return Err(Failure::new(&path, App::StorageForm));
            }
            optional = true;
        } else if path == "control" {
            if control {
                return Err(Failure::new(&path, App::DuplicateControl));
            }
            control = true;
        } else {
            return Err(Failure::new(&path, App::UnknownOwner));
        }
    }
    Ok((optional, control))
}

pub(super) struct Owner<'a> {
    pub(super) name: &'a syn::Ident,
    pub(super) inner: &'a syn::Type,
    pub(super) optional: bool,
    pub(super) control: bool,
    pub(super) loan: bool,
}

impl<'a> Owner<'a> {
    pub(super) fn parse(
        field: &'a syn::Field,
        coord: Option<&syn::Attribute>,
        [pin, dup_pin]: [Option<&syn::Attribute>; 2],
        [app, dup_app]: [Option<&syn::Attribute>; 2],
    ) -> Result<Self, Failure> {
        let Some(name) = &field.ident else {
            return Err(Failure::new(field, App::Named));
        };
        if let Some(attr) = coord {
            return Err(Failure::new(attr, App::CoordinateField));
        }
        let Some(pin) = pin else {
            return Err(Failure::new(field, App::PinRequired));
        };
        if let Some(extra) = dup_pin {
            return Err(Failure::new(extra, App::DuplicatePin));
        }
        if !matches!(pin.meta, syn::Meta::Path(_)) {
            return Err(Failure::new(&pin.meta, App::PinShape));
        }

        let Some(attr) = app else {
            return Err(Failure::new(field, App::OwnerRequired));
        };
        if let Some(extra) = dup_app {
            return Err(Failure::new(extra, App::Lifecycle));
        }

        let (optional, control) = match &attr.meta {
            syn::Meta::Path(_) => (false, false),
            syn::Meta::List(list) if list.tokens.is_empty() => {
                return Err(Failure::new(list, App::EmptyOwner));
            }
            syn::Meta::List(list) => options(list)?,
            syn::Meta::NameValue(value) => {
                return Err(Failure::new(value, App::OwnerShape));
            }
        };

        let inner = if optional {
            form::parse_option(&field.ty)?
        } else {
            &field.ty
        };
        Ok(Self {
            name,
            inner,
            optional,
            control,
            loan: false,
        })
    }

    pub(super) fn lend(&mut self) -> Result<(), Failure> {
        self.inner = form::parse_loan(self.inner)?;
        self.loan = true;
        Ok(())
    }
}
