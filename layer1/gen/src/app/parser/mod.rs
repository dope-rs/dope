mod options;

use syn::{ext::IdentExt as _, parse_quote, visit_mut, visit_mut::VisitMut as _};

use crate::{
    Failure,
    app::{Owner, Spec, State},
    failure::App,
    manifold::Brand,
};

/// Validates every field before classifying aggregate ownership failures.
pub(super) fn parse(
    input: &mut syn::DeriveInput,
    source: proc_macro2::TokenStream,
) -> Result<Spec<'_>, Failure> {
    use syn::{Data, Fields};

    use crate::manifold::attr;

    Receiver::apply(input);
    attr::check(&input.attrs)?;
    let (core, driver, coord, lending) = options::parse(&mut input.attrs)?;
    let data = match &input.data {
        Data::Struct(data) => data,
        Data::Enum(data) => {
            return Err(Failure::at(data.enum_token.span, App::Struct));
        }
        Data::Union(data) => {
            return Err(Failure::at(data.union_token.span, App::Struct));
        }
    };
    let named = match &data.fields {
        Fields::Named(named) => named,
        fields => {
            return Err(Failure::new(fields, App::Named));
        }
    };

    let brand = Brand::try_new(&input.generics, driver, source)?;
    let mut owners = Vec::with_capacity(named.named.len());
    let mut states = Vec::new();
    let mut project = false;
    for field in &named.named {
        let mut dispatch = None;
        let mut conflict = None;
        let mut position = None;
        let mut pins = [None; 2];
        let mut apps = [None; 2];
        for attr in &field.attrs {
            let Some(path) = attr.path().get_ident() else {
                continue;
            };
            if path == "dispatcher" {
                if dispatch.replace(attr).is_some() {
                    return Err(Failure::new(attr, App::DuplicateState));
                }
                continue;
            }
            let pair = if path == "pin" {
                &mut pins
            } else if path == "app" {
                &mut apps
            } else {
                if path == "coordinate" {
                    position.get_or_insert(attr);
                    conflict.get_or_insert(attr);
                } else if path == "manifold" {
                    conflict.get_or_insert(attr);
                }
                continue;
            };
            conflict.get_or_insert(attr);
            let index = usize::from(pair[0].is_some());
            pair[index].get_or_insert(attr);
        }
        let visible = if let Some(attr) = dispatch {
            states.push(State::parse(field, attr, conflict)?);
            true
        } else {
            let owner = Owner::parse(field, position, pins, apps)?;
            let visible = owner.control;
            project |= visible;
            owners.push(owner);
            visible
        };
        if coord
            && visible
            && field
                .ident
                .as_ref()
                .is_some_and(|name| name.unraw() == "step")
        {
            return Err(Failure::new(field, App::CoordinateStep));
        }
    }
    if lending {
        let [head, tail] = owners.as_mut_slice() else {
            return Err(Failure::new(&input.ident, App::Lifecycle));
        };
        if head.optional || tail.optional {
            return Err(Failure::new(&input.ident, App::Lifecycle));
        }
        head.lend()?;
    }

    Ok(Spec {
        input,
        project,
        owners,
        states,
        brand,
        coordinate: coord,
        lending,
        core,
    })
}

struct Receiver {
    ty: syn::TypePath,
}

impl Receiver {
    /// Keeps the declared owner when copied syntax enters generated helper types.
    fn apply(input: &mut syn::DeriveInput) {
        let name = &input.ident;
        let args = input.generics.split_for_impl().1;
        let mut ty: syn::TypePath = parse_quote!(#name #args);
        for segment in &mut ty.path.segments {
            if let syn::PathArguments::AngleBracketed(args) = &mut segment.arguments {
                args.colon2_token = Some(Default::default());
            }
        }
        Self { ty }.visit_derive_input_mut(input);
    }

    fn qualify(&self, qself: &mut Option<syn::QSelf>, path: &mut syn::Path) {
        if qself.is_some() || path.leading_colon.is_some() || path.segments.len() < 2 {
            return;
        }
        if !path
            .segments
            .first()
            .is_some_and(|part| part.ident == "Self" && part.arguments.is_empty())
        {
            return;
        }
        path.segments = path.segments.iter().skip(1).cloned().collect();
        path.leading_colon = Some(Default::default());
        *qself = Some(syn::QSelf {
            lt_token: Default::default(),
            ty: Box::new(syn::Type::Path(self.ty.clone())),
            position: 0,
            as_token: None,
            gt_token: Default::default(),
        });
    }
}

impl visit_mut::VisitMut for Receiver {
    fn visit_type_path_mut(&mut self, ty: &mut syn::TypePath) {
        self.qualify(&mut ty.qself, &mut ty.path);
        visit_mut::visit_type_path_mut(self, ty);
    }

    fn visit_expr_path_mut(&mut self, expr: &mut syn::ExprPath) {
        self.qualify(&mut expr.qself, &mut expr.path);
        visit_mut::visit_expr_path_mut(self, expr);
    }

    fn visit_path_mut(&mut self, path: &mut syn::Path) {
        if path.is_ident("Self") {
            *path = self.ty.path.clone();
        } else {
            visit_mut::visit_path_mut(self, path);
        }
    }

    /// Nested declarations establish their own receiver and generic scope.
    fn visit_stmt_mut(&mut self, stmt: &mut syn::Stmt) {
        if !matches!(stmt, syn::Stmt::Item(_)) {
            visit_mut::visit_stmt_mut(self, stmt);
        }
    }
}
