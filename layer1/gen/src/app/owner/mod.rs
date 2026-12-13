mod form;

use proc_macro2::TokenTree;

use crate::{Failure, failure::App};

#[derive(Clone, Copy)]
enum Attribute {
    Pin,
    Owner,
    Coordinate,
}

impl Attribute {
    fn matches(self, attr: &syn::Attribute) -> bool {
        let path = attr.path();
        match self {
            Self::Pin => path.is_ident("pin"),
            Self::Owner => path.is_ident("app"),
            Self::Coordinate => path.is_ident("coordinate"),
        }
    }

    fn get(self, attrs: &[syn::Attribute], skip: usize) -> Option<&syn::Attribute> {
        attrs.iter().filter(|attr| self.matches(attr)).nth(skip)
    }
}

fn options(
    paths: &[TokenTree],
    index: usize,
    optional: bool,
    control: bool,
) -> Result<(bool, bool), Failure> {
    let Some(token) = paths.get(index) else {
        return Ok((optional, control));
    };
    let TokenTree::Ident(path) = token else {
        return Err(Failure::at(token.span(), App::UnknownOwner));
    };
    let next = match paths.get(index + 1) {
        None => paths.len(),
        Some(TokenTree::Punct(mark)) if mark.as_char() == ',' => index + 2,
        Some(token) => return Err(Failure::at(token.span(), App::UnknownOwner)),
    };
    if path == "optional" {
        if optional {
            return Err(Failure::new(path, App::StorageForm));
        }
        options(paths, next, true, control)
    } else if path == "control" {
        if control {
            return Err(Failure::new(path, App::DuplicateControl));
        }
        options(paths, next, optional, true)
    } else {
        Err(Failure::new(path, App::UnknownOwner))
    }
}

pub(crate) struct Owner {
    name: syn::Ident,
    inner: syn::Type,
    optional: bool,
    control: bool,
    loan: bool,
}

impl Owner {
    pub(super) fn parse(field: &syn::Field) -> Result<Self, Failure> {
        let Some(name) = &field.ident else {
            return Err(Failure::new(field, App::Named));
        };
        if let Some(attr) = Attribute::Coordinate.get(&field.attrs, 0) {
            return Err(Failure::new(attr, App::CoordinateField));
        }
        let Some(pin) = Attribute::Pin.get(&field.attrs, 0) else {
            return Err(Failure::new(field, App::PinRequired));
        };
        if let Some(extra) = Attribute::Pin.get(&field.attrs, 1) {
            return Err(Failure::new(extra, App::DuplicatePin));
        }
        match &pin.meta {
            syn::Meta::Path(path) if path.is_ident("pin") => {}
            meta => {
                return Err(Failure::new(meta, App::PinShape));
            }
        }

        let Some(attr) = Attribute::Owner.get(&field.attrs, 0) else {
            return Err(Failure::new(field, App::OwnerRequired));
        };
        if let Some(extra) = Attribute::Owner.get(&field.attrs, 1) {
            return Err(Failure::new(extra, App::Lifecycle));
        }

        let (optional, control) = match &attr.meta {
            syn::Meta::Path(_) => (false, false),
            syn::Meta::List(list) if list.tokens.is_empty() => {
                return Err(Failure::new(list, App::EmptyOwner));
            }
            syn::Meta::List(list) => {
                let paths: Vec<_> = list.tokens.clone().into_iter().collect();
                options(&paths, 0, false, false)?
            }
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
            name: name.clone(),
            inner: inner.clone(),
            optional,
            control,
            loan: false,
        })
    }

    pub(super) fn loan(&mut self, head: bool) -> Result<(), Failure> {
        if head {
            self.inner = form::parse_loan(&self.inner)?.clone();
            self.loan = true;
        }
        Ok(())
    }

    pub(crate) fn name(&self) -> &syn::Ident {
        &self.name
    }

    pub(crate) fn inner(&self) -> &syn::Type {
        &self.inner
    }

    pub(crate) const fn is_optional(&self) -> bool {
        self.optional
    }

    pub(crate) const fn is_loan(&self) -> bool {
        self.loan
    }

    pub(crate) const fn is_control(&self) -> bool {
        self.control
    }
}
