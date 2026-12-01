//! Arguments of `#[funnel]`, `#[funnel_bypass]` and `funnel_bypass_expr!`.
//!
//! The macros do not change the code. They only check their arguments, so that
//! a typo fails the build. `scripts/lint-funnels.sh` reads the arguments from
//! the source and makes the ast-grep rules from them.
//!
//! `id` must be the first argument, because the script finds an exemption by
//! the text `funnel(id = "<id>"` or `funnel_bypass(id = "<id>"`.

use proc_macro2::{Span, TokenStream};
use syn::parse::{Parse, ParseStream};
use syn::punctuated::Punctuated;
use syn::{Expr, ExprArray, ExprLit, Lit, LitStr, MetaNameValue, Token};

/// The arguments of `#[funnel(...)]`.
pub struct FunnelArgs;

impl Parse for FunnelArgs {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let args = Punctuated::<MetaNameValue, Token![,]>::parse_terminated(input)?;
        let mut args = args.into_iter();
        parse_id(args.next(), input.span())?;
        let mut bans = None;
        let mut scope = None;
        for arg in args {
            let key = key_of(&arg)?;
            match key.as_str() {
                "bans" => bans = Some(non_empty_str_array(&arg)?),
                "scope" => scope = Some(non_empty_str_array(&arg)?),
                "ignores" => {
                    str_array(&arg)?;
                }
                _ => {
                    return Err(syn::Error::new_spanned(
                        &arg.path,
                        "expected `bans`, `scope` or `ignores`",
                    ))
                }
            }
        }
        // A funnel with several entry points has one attribute with the rule
        // (`bans` and `scope`). The other entry points have only the `id`.
        if bans.is_some() != scope.is_some() {
            return Err(syn::Error::new(
                input.span(),
                "`bans` and `scope` must be given together",
            ));
        }
        Ok(FunnelArgs)
    }
}

/// The arguments of `#[funnel_bypass(...)]`.
pub struct BypassArgs;

impl Parse for BypassArgs {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let args = Punctuated::<MetaNameValue, Token![,]>::parse_terminated(input)?;
        parse_bypass_args(args.into_iter().collect(), input.span())?;
        Ok(BypassArgs)
    }
}

/// The input of `funnel_bypass_expr!(id = "...", reason = "...", <expr>)`.
pub struct BypassExpr {
    pub expr: Expr,
}

impl Parse for BypassExpr {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let span = input.span();
        let mut args = Vec::new();
        for _ in 0..2 {
            args.push(input.parse::<MetaNameValue>()?);
            input.parse::<Token![,]>()?;
        }
        parse_bypass_args(args, span)?;
        let expr = input.parse::<Expr>()?;
        input.parse::<Option<Token![,]>>()?;
        Ok(BypassExpr { expr })
    }
}

fn parse_bypass_args(args: Vec<MetaNameValue>, span: Span) -> syn::Result<()> {
    let mut args = args.into_iter();
    parse_id(args.next(), span)?;
    let reason = args
        .next()
        .ok_or_else(|| syn::Error::new(span, "expected `reason = \"...\"` after `id`"))?;
    if key_of(&reason)? != "reason" {
        return Err(syn::Error::new_spanned(&reason.path, "expected `reason`"));
    }
    if str_lit(&reason.value)?.value().trim().is_empty() {
        return Err(syn::Error::new_spanned(&reason.value, "`reason` is empty"));
    }
    if let Some(extra) = args.next() {
        return Err(syn::Error::new_spanned(&extra, "unexpected argument"));
    }
    Ok(())
}

fn parse_id(arg: Option<MetaNameValue>, span: Span) -> syn::Result<()> {
    let arg = arg.ok_or_else(|| syn::Error::new(span, "expected `id = \"...\"` first"))?;
    if key_of(&arg)? != "id" {
        return Err(syn::Error::new_spanned(
            &arg.path,
            "`id` must be the first argument",
        ));
    }
    let id = str_lit(&arg.value)?;
    let valid = id.value().starts_with(|c: char| c.is_ascii_lowercase())
        && id
            .value()
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-');
    if !valid {
        return Err(syn::Error::new_spanned(
            id,
            "`id` must be kebab-case, for example \"table-column-read\"",
        ));
    }
    Ok(())
}

fn key_of(arg: &MetaNameValue) -> syn::Result<String> {
    arg.path
        .get_ident()
        .map(ToString::to_string)
        .ok_or_else(|| syn::Error::new_spanned(&arg.path, "expected a plain name"))
}

fn non_empty_str_array(arg: &MetaNameValue) -> syn::Result<()> {
    if str_array(arg)? == 0 {
        return Err(syn::Error::new_spanned(&arg.value, "the list is empty"));
    }
    Ok(())
}

fn str_array(arg: &MetaNameValue) -> syn::Result<usize> {
    let Expr::Array(ExprArray { elems, .. }) = &arg.value else {
        return Err(syn::Error::new_spanned(
            &arg.value,
            "expected a list of strings: [\"...\", ...]",
        ));
    };
    for elem in elems {
        str_lit(elem)?;
    }
    Ok(elems.len())
}

fn str_lit(expr: &Expr) -> syn::Result<&LitStr> {
    match expr {
        Expr::Lit(ExprLit {
            lit: Lit::Str(lit), ..
        }) => Ok(lit),
        _ => Err(syn::Error::new_spanned(expr, "expected a string literal")),
    }
}

/// Checks the arguments and returns `item` unchanged.
pub fn passthrough<T: Parse>(attr: TokenStream, item: TokenStream) -> TokenStream {
    match syn::parse2::<T>(attr) {
        Ok(_) => item,
        Err(error) => {
            let mut out = error.to_compile_error();
            out.extend(item);
            out
        }
    }
}
