use syn::{GenericArgument, PathArguments, Type, spanned::Spanned as _};

use crate::{Failure, failure::App};

fn inner<'a>(ty: &'a Type, name: &str) -> Option<&'a Type> {
    let Type::Path(path) = ty else {
        return None;
    };
    if path.qself.is_some() {
        return None;
    }
    let segment = path.path.segments.last()?;
    let PathArguments::AngleBracketed(args) = &segment.arguments else {
        return None;
    };
    if segment.ident != name || args.args.len() != 1 {
        return None;
    }
    match args.args.first()? {
        GenericArgument::Type(inner) => Some(inner),
        _ => None,
    }
}

pub(super) fn parse_option(ty: &Type) -> Result<&Type, Failure> {
    inner(ty, "Option").ok_or_else(|| Failure::at(ty.span(), App::OptionalType))
}

pub(super) fn parse_loan(ty: &Type, head: bool) -> Result<&Type, Failure> {
    let inner = inner(ty, if head { "Pin" } else { "ManuallyDrop" });
    let inner = if head {
        match inner {
            Some(Type::Reference(borrow)) if borrow.mutability.is_some() => {
                Some(borrow.elem.as_ref())
            }
            _ => None,
        }
    } else {
        inner
    };
    inner.ok_or_else(|| Failure::at(ty.span(), App::Lifecycle))
}
