use proc_macro2::TokenTree;

use crate::{Failure, failure::App};

pub(super) struct State<'a> {
    pub(super) name: &'a syn::Ident,
    pub(super) ty: &'a syn::Type,
    pub(super) scheduled: bool,
}

impl<'a> State<'a> {
    pub(super) fn parse(
        field: &'a syn::Field,
        attr: &syn::Attribute,
        conflict: Option<&syn::Attribute>,
    ) -> Result<Self, Failure> {
        let list = match &attr.meta {
            syn::Meta::List(list) => list,
            syn::Meta::Path(path) => {
                return Err(Failure::new(path, App::StateShape));
            }
            syn::Meta::NameValue(value) => {
                return Err(Failure::new(value, App::StateShape));
            }
        };

        let mut roles = list.tokens.clone().into_iter();
        let Some(TokenTree::Ident(role)) = roles.next() else {
            return Err(Failure::new(attr, App::StateRole));
        };
        if roles.next().is_some() {
            return Err(Failure::new(attr, App::StateRole));
        }
        let schedule = if role == "state" {
            false
        } else if role == "schedule" {
            true
        } else {
            return Err(Failure::new(&role, App::StateName));
        };

        if let Some(conflict) = conflict {
            return Err(Failure::new(conflict, App::StateConflict));
        }
        let Some(name) = &field.ident else {
            return Err(Failure::new(field, App::Named));
        };
        Ok(Self {
            name,
            ty: &field.ty,
            scheduled: schedule,
        })
    }
}
