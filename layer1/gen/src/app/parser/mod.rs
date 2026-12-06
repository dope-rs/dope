mod options;

use syn::{ext::IdentExt as _, parse_quote, visit_mut, visit_mut::VisitMut as _};

use crate::{
    Failure,
    app::{Owner, Spec, State},
    failure::App,
    manifold::{Brand, Inference},
};

/// Validates every field before classifying aggregate ownership failures.
pub(super) fn parse(mut input: syn::DeriveInput) -> Result<Spec, Failure> {
    use syn::{Data, Fields};

    use crate::manifold::attr;

    let source = quote::ToTokens::to_token_stream(&input);
    Receiver::apply(&mut input);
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

    let brand = match driver {
        Some(lifetime) => Brand::explicit(&input.generics, &source, &lifetime)?,
        None => match Brand::infer(&input.generics, &source) {
            Inference::Selected(brand) => brand,
            Inference::Ambiguous => {
                return Err(Failure::new(&input.generics, App::DriverLifetime));
            }
        },
    };
    let mut owners = Vec::<Owner>::with_capacity(named.named.len());
    let mut states = Vec::new();
    for field in &named.named {
        let visible = if let Some(state) = State::parse(field)? {
            states.push(state);
            true
        } else {
            let owner = Owner::parse(field)?;
            let visible = owner.is_control();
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
        if owners.len() != 2 || owners.iter().any(Owner::is_optional) {
            return Err(Failure::new(&input.ident, App::Lifecycle));
        }
        for (index, owner) in owners.iter_mut().enumerate() {
            owner.loan(index == 0)?;
        }
    }

    Ok(Spec {
        name: input.ident,
        generics: input.generics,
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
