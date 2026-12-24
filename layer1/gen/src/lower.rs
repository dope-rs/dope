use std::mem;
use syn::{token, visit_mut};

struct Lower<'a> {
    home: &'a syn::Path,
    frame: &'a syn::Ident,
    depth: usize,
    exit: Option<syn::Label>,
    error: Option<syn::Error>,
}

pub(crate) fn walk(home: &syn::Path, frame: &syn::Ident, body: &mut syn::Block) -> syn::Result<()> {
    use syn::{Item, visit_mut::VisitMut};
    let mut walk = Lower {
        home,
        frame,
        depth: 0,
        exit: None,
        error: None,
    };
    walk.visit_block_mut(body);
    if let Some(error) = walk.error {
        return Err(error);
    }
    let imports = quote::quote! {
        use #home::{Op as _, several::{Join as _, TryJoin as _}};
    };
    body.stmts
        .insert(0, syn::Stmt::Item(Item::Verbatim(imports)));
    Ok(())
}

pub(crate) fn take(
    block: &mut syn::Block,
    label: Option<syn::Label>,
    attrs: Vec<syn::Attribute>,
) -> syn::Expr {
    syn::Expr::Block(syn::ExprBlock {
        attrs,
        label,
        block: syn::Block {
            brace_token: block.brace_token,
            stmts: mem::take(&mut block.stmts),
        },
    })
}

fn inline(expr: &mut syn::Expr) -> Option<&mut syn::ExprAsync> {
    match expr {
        syn::Expr::Async(child) if child.capture.is_none() => Some(child),
        syn::Expr::Paren(p) if p.attrs.is_empty() => inline(&mut p.expr),
        syn::Expr::Group(g) if g.attrs.is_empty() => inline(&mut g.expr),
        _ => None,
    }
}

fn contains(tokens: proc_macro2::TokenStream, inner: bool) -> bool {
    use proc_macro2::TokenTree;
    tokens.into_iter().any(|token| match token {
        TokenTree::Group(group) => contains(group.stream(), inner),
        TokenTree::Ident(id) => id == "await" || (inner && id == "return"),
        TokenTree::Punct(p) => inner && p.as_char() == '?',
        TokenTree::Literal(_) => false,
    })
}

impl Lower<'_> {
    fn at(&self, span: proc_macro2::Span) -> proc_macro2::TokenStream {
        use quote::ToTokens;
        self.home
            .to_token_stream()
            .into_iter()
            .map(|mut token| {
                token.set_span(span);
                token
            })
            .collect()
    }

    fn exit(&mut self) -> &syn::Lifetime {
        let label = self.exit.get_or_insert_with(|| {
            let span = proc_macro2::Span::mixed_site();
            syn::Label {
                name: syn::Lifetime::new(&format!("'__exit{}", self.depth), span),
                colon_token: token::Colon(span),
            }
        });
        &label.name
    }

    fn wait(&mut self, node: &mut syn::ExprAwait) -> Option<syn::Expr> {
        use syn::visit_mut::VisitMut;
        if let Some(child) = inline(&mut node.base) {
            use std::mem::replace;
            let outer = self.exit.take();
            self.depth += 1;
            self.visit_block_mut(&mut child.block);
            self.depth -= 1;
            let label = replace(&mut self.exit, outer);
            let mut attrs = mem::take(&mut node.attrs);
            attrs.append(&mut child.attrs);
            return Some(take(&mut child.block, label, attrs));
        }
        self.visit_expr_mut(&mut node.base);
        let mut base = &*node.base;
        while let syn::Expr::Paren(p) = base
            && p.attrs.is_empty()
        {
            base = &p.expr;
        }
        let last = match base {
            syn::Expr::Call(call) => call.args.pairs().next_back(),
            syn::Expr::MethodCall(call) => call.args.pairs().next_back(),
            _ => None,
        };
        if let Some(pair) = last
            && let syn::Expr::Path(arg) = pair.into_value()
            && arg.path.is_ident(self.frame)
        {
            return None;
        }
        let span = node.await_token.span;
        let home = self.at(span);
        let mut name = self.frame.clone();
        name.set_span(self.frame.span().located_at(span));
        let attrs = mem::take(&mut node.attrs);
        let mut look = node.clone();
        let site = proc_macro2::Span::mixed_site().located_at(span);
        *look.base = syn::Expr::Verbatim(quote::quote_spanned!(site=> look));
        Some(syn::Expr::Verbatim(quote::quote_spanned!(site=>
            #(#attrs)*
            (match #home::Await::wait(#base, #name).now() {
                first => match first {
                    ::core::ops::ControlFlow::Break(out) => out,
                    ::core::ops::ControlFlow::Continue(look) => #look,
                },
            })
        )))
    }

    fn child(&self, child: &mut syn::ExprAsync) -> syn::Result<syn::Expr> {
        use crate::names::frame;
        let home = self.home;
        let block = &mut child.block;
        let name = frame(quote::quote!(#block));
        walk(home, &name, block)?;
        let (attrs, capture) = (&child.attrs, &child.capture);
        Ok(syn::Expr::Verbatim(quote::quote! {
            #(#attrs)* #home::Fiber::new(async #capture |#name| #block)
        }))
    }

    fn matches(&self, path: &syn::Path) -> bool {
        let mut parts = path.segments.pairs();
        if !parts
            .next_back()
            .is_some_and(|s| s.into_value().ident == "block")
        {
            return false;
        }
        if parts.len() == 0 {
            return path.leading_colon.is_none();
        }
        if parts.len() == 1
            && path
                .segments
                .get(0)
                .is_some_and(|s| s.ident == "dope_fiber")
        {
            return true;
        }
        parts.map(|s| &s.into_value().ident).eq(self
            .home
            .segments
            .pairs()
            .map(|s| &s.into_value().ident))
    }

    fn nested(&mut self, mac: &mut syn::Macro, attrs: &[syn::Attribute]) -> Option<syn::Expr> {
        use crate::expand::scope;
        use syn::parse::Parser;
        let child = scope.parse2(mem::take(&mut mac.tokens)).and_then(|scope| {
            use crate::expand::block;
            block(scope, Some(self.home))
        });
        match child {
            Ok(op) => Some(syn::Expr::Verbatim(quote::quote!(#(#attrs)* #op))),
            Err(error) => {
                self.error = Some(error);
                None
            }
        }
    }
}

impl visit_mut::VisitMut for Lower<'_> {
    fn visit_attributes_mut(&mut self, _: &mut Vec<syn::Attribute>) {}

    fn visit_block_mut(&mut self, block: &mut syn::Block) {
        use syn::visit_mut::visit_block_mut;
        if let Some(last) = block.stmts.last_mut()
            && let syn::Stmt::Macro(value) = last
            && value.semi_token.is_none()
            && self.matches(&value.mac.path)
        {
            *last = syn::Stmt::Expr(
                syn::Expr::Macro(syn::ExprMacro {
                    attrs: mem::take(&mut value.attrs),
                    mac: value.mac.clone(),
                }),
                None,
            );
        }
        visit_block_mut(self, block);
    }

    fn visit_stmt_mut(&mut self, stmt: &mut syn::Stmt) {
        if self.error.is_some() || matches!(stmt, syn::Stmt::Item(_)) {
            return;
        }
        if let syn::Stmt::Macro(value) = stmt
            && self.matches(&value.mac.path)
        {
            if let Some(op) = self.nested(&mut value.mac, &value.attrs) {
                *stmt = syn::Stmt::Expr(op, Some(token::Semi::default()));
            }
        } else {
            use syn::visit_mut::visit_stmt_mut;
            visit_stmt_mut(self, stmt);
        }
    }

    fn visit_expr_mut(&mut self, node: &mut syn::Expr) {
        if self.error.is_some() {
            return;
        }
        match node {
            syn::Expr::Closure(_) => {}
            syn::Expr::Async(child) => match self.child(child) {
                Ok(fiber) => *node = fiber,
                Err(error) => self.error = Some(error),
            },
            syn::Expr::Await(value) => {
                if let Some(block) = self.wait(value) {
                    *node = block;
                }
            }
            syn::Expr::Return(ret) if self.depth != 0 => {
                use syn::visit_mut::visit_expr_return_mut;
                visit_expr_return_mut(self, ret);
                *node = syn::Expr::Break(syn::ExprBreak {
                    attrs: mem::take(&mut ret.attrs),
                    break_token: token::Break(ret.return_token.span),
                    label: Some(self.exit().clone()),
                    expr: ret.expr.take(),
                });
            }
            syn::Expr::Try(step) if self.depth != 0 => {
                use syn::{ExprMatch, parse_quote_spanned};
                self.visit_expr_mut(&mut step.expr);
                let span = step.question_token.span;
                let home = self.at(span);
                let exit = self.exit();
                let input = &step.expr;
                let mut branch: ExprMatch = parse_quote_spanned!(span=> match () {
                    ::core::ops::ControlFlow::Continue(value) => value,
                    ::core::ops::ControlFlow::Break(error) => break #exit error,
                });
                branch.attrs = mem::take(&mut step.attrs);
                *branch.expr = syn::Expr::Verbatim(
                    quote::quote_spanned!(span=> #home::Branch::branch(#input)),
                );
                *node = syn::Expr::Match(branch);
            }
            syn::Expr::Macro(value) if self.matches(&value.mac.path) => {
                if let Some(child) = self.nested(&mut value.mac, &value.attrs) {
                    *node = child;
                }
            }
            _ => {
                use syn::visit_mut::visit_expr_mut;
                visit_expr_mut(self, node);
            }
        }
    }

    fn visit_macro_mut(&mut self, mac: &mut syn::Macro) {
        use crate::input::form;
        if self.error.is_some() {
            return;
        }
        if let Some(form) = form(&mac.path) {
            use crate::input::turn;
            turn(mac, self, form);
        } else if contains(mac.tokens.clone(), self.depth != 0) {
            self.error = Some(syn::Error::new_spanned(
                mac,
                "`await` does not reach into this macro: write `let value = question.await?;` in front of it, and `value` in it",
            ));
        }
    }
}
