use std::collections::{BTreeMap, BTreeSet};

use syn::parse::Parser;
use syn::punctuated::Punctuated;
use syn::visit::{self, Visit};
use syn::{Attribute, Block, Expr, Item, Lit, Pat, Path, Stmt, Token, UseTree};
use syn::{Meta as AttributeMeta, MetaList as AttributeList};

const SDK: &str = "faucet_conformance";

type Cfg = BTreeMap<String, BTreeSet<String>>;
type Scope = BTreeMap<String, Vec<String>>;

pub fn calls(
    source: &str,
    cfg: &Cfg,
    features: &BTreeSet<String>,
) -> syn::Result<BTreeSet<String>> {
    let file = syn::parse_file(source)?;
    let mut scan = Scan {
        cfg,
        features,
        scopes: Vec::new(),
        calls: BTreeSet::new(),
        error: None,
    };
    if scan.attributes(&file.attrs).enabled {
        scan.tests(&file.items);
    }
    match scan.error {
        Some(error) => Err(error),
        None => Ok(scan.calls),
    }
}

fn arguments(list: &AttributeList) -> syn::Result<Punctuated<AttributeMeta, Token![,]>> {
    Punctuated::parse_terminated.parse2(list.tokens.clone())
}

#[derive(Default)]
struct Attributes {
    enabled: bool,
    test: bool,
    ignored: bool,
}

struct Scan<'a> {
    cfg: &'a Cfg,
    features: &'a BTreeSet<String>,
    scopes: Vec<Scope>,
    calls: BTreeSet<String>,
    error: Option<syn::Error>,
}

impl Scan<'_> {
    fn predicate(&self, meta: &AttributeMeta) -> syn::Result<bool> {
        match meta {
            AttributeMeta::Path(path) if path.is_ident("true") => return Ok(true),
            AttributeMeta::Path(path) if path.is_ident("false") => return Ok(false),
            AttributeMeta::Path(path) if path.is_ident("unix") || path.is_ident("windows") => {
                return Ok(self.cfg.contains_key(&path.segments[0].ident.to_string()));
            }
            AttributeMeta::Path(path) => {
                if let Some(key) = path.get_ident()
                    && self.cfg.contains_key(&key.to_string())
                {
                    return Ok(true);
                }
            }
            AttributeMeta::NameValue(pair) => {
                if let Expr::Lit(expr) = &pair.value
                    && let Lit::Str(value) = &expr.lit
                    && let Some(key) = pair.path.get_ident()
                {
                    if key == "feature" {
                        return Ok(self.features.contains(&value.value()));
                    }
                    if let Some(values) = self.cfg.get(&key.to_string()) {
                        return Ok(values.contains(&value.value()));
                    }
                }
            }
            AttributeMeta::List(list) => {
                let args = arguments(list)?;
                if list.path.is_ident("not") && args.len() == 1 {
                    return self.predicate(&args[0]).map(|result| !result);
                }
                let all = list.path.is_ident("all");
                if all || list.path.is_ident("any") {
                    let mut unknown = None;
                    for arg in &args {
                        match self.predicate(arg) {
                            Ok(value) if value != all => return Ok(value),
                            Ok(_) => {}
                            Err(error) => unknown = Some(error),
                        }
                    }
                    return unknown.map_or(Ok(all), Err);
                }
            }
        }
        Err(syn::Error::new_spanned(
            meta,
            "unknown conformance cfg condition",
        ))
    }

    fn attribute(&self, meta: &AttributeMeta, result: &mut Attributes) -> syn::Result<()> {
        if let AttributeMeta::List(list) = meta {
            if list.path.is_ident("cfg") {
                result.enabled &= self.predicate(&syn::parse2(list.tokens.clone())?)?;
            } else if list.path.is_ident("cfg_attr") {
                let args = arguments(list)?;
                let mut args = args.iter();
                let predicate = args.next().ok_or_else(|| {
                    syn::Error::new_spanned(list, "cfg_attr requires a predicate")
                })?;
                if self.predicate(predicate)? {
                    for nested in args {
                        self.attribute(nested, result)?;
                    }
                }
            }
        }
        let path = meta.path();
        result.ignored |= path.is_ident("ignore");
        result.test |= path.is_ident("test")
            || path.segments.len() == 2
                && path.segments[0].ident == "tokio"
                && path.segments[1].ident == "test";
        Ok(())
    }

    fn attributes(&mut self, attrs: &[Attribute]) -> Attributes {
        let mut result = Attributes {
            enabled: true,
            ..Attributes::default()
        };
        let mut unknown = None;
        for attr in attrs {
            if let Err(error) = self.attribute(&attr.meta, &mut result) {
                unknown = Some(error);
            }
            if !result.enabled {
                return result;
            }
        }
        if let Some(error) = unknown {
            self.error.get_or_insert(error);
            result.enabled = false;
        }
        result
    }

    fn tests(&mut self, items: &[Item]) {
        let outer = std::mem::take(&mut self.scopes);
        let scope = self.item_scope(items);
        self.scopes.push(scope);
        for item in items {
            match item {
                Item::Fn(item) => {
                    let attrs = self.attributes(&item.attrs);
                    if attrs.enabled && attrs.test && !attrs.ignored {
                        self.visit_block(&item.block);
                    }
                }
                Item::Mod(item) if self.attributes(&item.attrs).enabled => {
                    if let Some((_, items)) = &item.content {
                        self.tests(items);
                    }
                }
                _ => {}
            }
        }
        self.scopes = outer;
    }

    fn item_scope<'ast>(&mut self, items: impl IntoIterator<Item = &'ast Item>) -> Scope {
        let mut scope = Scope::new();
        let mut imports = Vec::new();
        for item in items {
            match item {
                Item::Use(item) => imports.push(item),
                Item::ExternCrate(item) if self.attributes(&item.attrs).enabled => {
                    let name = item.rename.as_ref().map_or(&item.ident, |(_, name)| name);
                    scope.insert(name.to_string(), vec![item.ident.to_string()]);
                }
                _ => {
                    if let Some((attrs, name)) = item_binding(item)
                        && self.attributes(attrs).enabled
                    {
                        scope.insert(name.to_string(), Vec::new());
                    }
                }
            }
        }
        let sdk_shadowed = scope.get(SDK).is_some_and(Vec::is_empty)
            || (!scope.contains_key(SDK)
                && self
                    .scopes
                    .iter()
                    .rev()
                    .find_map(|scope| scope.get(SDK))
                    .is_some_and(Vec::is_empty));
        for item in imports {
            if self.attributes(&item.attrs).enabled {
                bind_use(
                    &item.tree,
                    &mut Vec::new(),
                    &mut scope,
                    sdk_shadowed && item.leading_colon.is_none(),
                );
            }
        }
        scope
    }

    fn resolve(&self, path: &Path) -> Option<Vec<String>> {
        let mut segments = path.segments.iter().map(|s| s.ident.to_string());
        let first = segments.next()?;
        let binding = if path.leading_colon.is_none() {
            self.scopes.iter().rev().find_map(|scope| scope.get(&first))
        } else {
            None
        };
        let mut resolved = match binding {
            Some(path) if path.first().is_some_and(|name| name == SDK) => path.clone(),
            None if first == SDK => vec![first],
            _ => return None,
        };
        resolved.extend(segments);
        Some(resolved)
    }

    fn visit_condition(&mut self, expr: &Expr) {
        if !self.attributes(expr_attributes(expr)).enabled {
            return;
        }
        match expr {
            Expr::Let(expr) => {
                self.visit_expr(&expr.expr);
                let mut scope = Scope::new();
                Bindings(&mut scope).visit_pat(&expr.pat);
                self.scopes.push(scope);
            }
            Expr::Binary(expr) if matches!(expr.op, syn::BinOp::And(_)) => {
                self.visit_condition(&expr.left);
                self.visit_condition(&expr.right);
            }
            _ => visit::visit_expr(self, expr),
        }
    }

    fn with_patterns<'ast>(
        &mut self,
        patterns: impl IntoIterator<Item = &'ast Pat>,
        visit: impl FnOnce(&mut Self),
    ) {
        let mut scope = Scope::new();
        for pattern in patterns {
            Bindings(&mut scope).visit_pat(pattern);
        }
        self.scopes.push(scope);
        visit(self);
        self.scopes.pop();
    }
}

fn item_binding(item: &Item) -> Option<(&[Attribute], &syn::Ident)> {
    Some(match item {
        Item::Const(item) => (&item.attrs, &item.ident),
        Item::Enum(item) => (&item.attrs, &item.ident),
        Item::Fn(item) => (&item.attrs, &item.sig.ident),
        Item::Mod(item) => (&item.attrs, &item.ident),
        Item::Static(item) => (&item.attrs, &item.ident),
        Item::Struct(item) => (&item.attrs, &item.ident),
        Item::Type(item) => (&item.attrs, &item.ident),
        Item::Union(item) => (&item.attrs, &item.ident),
        _ => return None,
    })
}

fn bind_use(tree: &UseTree, prefix: &mut Vec<String>, scope: &mut Scope, sdk_shadowed: bool) {
    let insert = |scope: &mut Scope, name, mut path: Vec<String>| {
        if sdk_shadowed && path.first().is_some_and(|part| part == SDK) {
            path.clear();
        }
        scope.insert(name, path);
    };
    match tree {
        UseTree::Path(path) => {
            prefix.push(path.ident.to_string());
            bind_use(&path.tree, prefix, scope, sdk_shadowed);
            prefix.pop();
        }
        UseTree::Group(group) => {
            for tree in &group.items {
                bind_use(tree, prefix, scope, sdk_shadowed);
            }
        }
        UseTree::Name(name) => {
            let name = name.ident.to_string();
            let mut path = prefix.clone();
            if name == "self" {
                if let Some(name) = path.last() {
                    insert(scope, name.clone(), path);
                }
            } else {
                path.push(name.clone());
                insert(scope, name, path);
            }
        }
        UseTree::Rename(rename) => {
            let mut path = prefix.clone();
            if rename.ident != "self" {
                path.push(rename.ident.to_string());
            }
            insert(scope, rename.rename.to_string(), path);
        }
        UseTree::Glob(_) => {}
    }
}

struct Bindings<'a>(&'a mut Scope);

impl<'ast> Visit<'ast> for Bindings<'_> {
    fn visit_pat_ident(&mut self, pattern: &'ast syn::PatIdent) {
        self.0.insert(pattern.ident.to_string(), Vec::new());
        visit::visit_pat_ident(self, pattern);
    }
}

impl<'ast> Visit<'ast> for Scan<'_> {
    fn visit_block(&mut self, block: &'ast Block) {
        let start = self.scopes.len();
        let scope = self.item_scope(block.stmts.iter().filter_map(|stmt| match stmt {
            Stmt::Item(item) => Some(item),
            _ => None,
        }));
        self.scopes.push(scope);
        for stmt in &block.stmts {
            match stmt {
                Stmt::Local(local) if self.attributes(&local.attrs).enabled => {
                    if let Some(init) = &local.init {
                        self.visit_expr(&init.expr);
                        if let Some((_, expr)) = &init.diverge {
                            self.visit_expr(expr);
                        }
                    }
                    let mut bindings = Scope::new();
                    Bindings(&mut bindings).visit_pat(&local.pat);
                    self.scopes.push(bindings);
                }
                Stmt::Expr(expr, _) => self.visit_expr(expr),
                _ => {}
            }
        }
        self.scopes.truncate(start);
    }

    fn visit_expr(&mut self, expr: &'ast Expr) {
        if self.attributes(expr_attributes(expr)).enabled {
            visit::visit_expr(self, expr);
        }
    }

    fn visit_expr_call(&mut self, call: &'ast syn::ExprCall) {
        if let Expr::Path(func) = &*call.func
            && func.qself.is_none()
            && let Some(path) = self.resolve(&func.path)
        {
            match path.as_slice() {
                [_, name] if name.starts_with("assert_") => {
                    self.calls.insert(name.clone());
                }
                [_, module, name] if module == "calls" && name.starts_with("assert_") => {
                    self.calls.insert(name.clone());
                }
                _ => {}
            }
        }
        visit::visit_expr_call(self, call);
    }

    fn visit_expr_closure(&mut self, expr: &'ast syn::ExprClosure) {
        self.with_patterns(&expr.inputs, |scan| scan.visit_expr(&expr.body));
    }

    fn visit_expr_if(&mut self, expr: &'ast syn::ExprIf) {
        let start = self.scopes.len();
        self.visit_condition(&expr.cond);
        self.visit_block(&expr.then_branch);
        self.scopes.truncate(start);
        if let Some((_, branch)) = &expr.else_branch {
            self.visit_expr(branch);
        }
    }

    fn visit_expr_while(&mut self, expr: &'ast syn::ExprWhile) {
        let start = self.scopes.len();
        self.visit_condition(&expr.cond);
        self.visit_block(&expr.body);
        self.scopes.truncate(start);
    }

    fn visit_expr_for_loop(&mut self, expr: &'ast syn::ExprForLoop) {
        self.visit_expr(&expr.expr);
        self.with_patterns([&*expr.pat], |scan| scan.visit_block(&expr.body));
    }

    fn visit_arm(&mut self, arm: &'ast syn::Arm) {
        if self.attributes(&arm.attrs).enabled {
            let (pattern, guard) = match &arm.pat {
                syn::Pat::Guard(pattern) => (&*pattern.pat, Some(&*pattern.guard)),
                pattern => (pattern, None),
            };
            self.with_patterns([pattern], |scan| {
                if let Some(guard) = guard {
                    scan.visit_expr(guard);
                }
                scan.visit_expr(&arm.body);
            });
        }
    }
}

fn expr_attributes(expr: &Expr) -> &[Attribute] {
    macro_rules! attrs {
        ($($variant:ident),* $(,)?) => {
            match expr {
                $(Expr::$variant(expr) => &expr.attrs,)*
                _ => &[],
            }
        };
    }
    attrs!(
        Array, Assign, Async, Await, Binary, Block, Break, Call, Cast, Closure, Const, Continue,
        Field, ForLoop, Group, If, Index, Infer, Let, Lit, Loop, Macro, Match, MethodCall, Paren,
        Path, Range, RawAddr, Reference, Repeat, Return, Struct, Try, TryBlock, Tuple, Unary,
        Unsafe, While, Yield,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn linux(source: &str, features: &[&str]) -> syn::Result<BTreeSet<String>> {
        calls(
            source,
            &Cfg::from([
                ("test".into(), BTreeSet::new()),
                ("unix".into(), BTreeSet::new()),
                ("target_os".into(), BTreeSet::from(["linux".into()])),
            ]),
            &features.iter().map(|feature| (*feature).into()).collect(),
        )
    }

    #[test]
    fn resolves_grouped_direct_and_crate_aliases() {
        let source = r#"
            use faucet_conformance as sdk;
            use faucet_conformance::{self as conf, calls::{assert_sink_call_deadline as deadline}};
            #[tokio::test]
            async fn proof() {
                use faucet_conformance::assert_capabilities_truthful as truthful;
                deadline::<_, X>().await;
                sdk::assert_descriptor_matches_sink();
                conf::assert_write_modes_truthful();
                truthful().await;
                ::faucet_conformance::assert_idempotent_replay().await;
            }
        "#;
        assert_eq!(
            linux(source, &[]).unwrap(),
            [
                "assert_capabilities_truthful",
                "assert_descriptor_matches_sink",
                "assert_idempotent_replay",
                "assert_sink_call_deadline",
                "assert_write_modes_truthful",
            ]
            .map(str::to_owned)
            .into()
        );
    }

    #[test]
    fn excludes_other_bindings_and_non_tests() {
        let source = r#"
            use faucet_conformance::assert_descriptor_matches_sink;
            use faucet_conformance as conf;
            use unrelated::assert_sink_call_deadline;
            fn assert_idempotent_replay() {}
            fn unused() { faucet_conformance::assert_partial_outcomes_truthful(); }
            #[test]
            fn proof() {
                let assert_descriptor_matches_sink = || {};
                assert_descriptor_matches_sink();
                assert_idempotent_replay();
                assert_sink_call_deadline();
                unrelated::assert_cancellation_flushes();
                if let Some(assert_bookmark_roundtrip) = unrelated::fixture() {
                    assert_bookmark_roundtrip();
                }
                // faucet_conformance::assert_overwrite_lifecycle();
                "faucet_conformance::assert_schema_evolution_effective()";
            }
            #[test]
            fn local_scope() {
                use other as conf;
                conf::assert_batch_atomicity_truthful();
            }
            mod elsewhere {
                mod faucet_conformance {
                    pub fn assert_bookmark_roundtrip() {}
                }
                use faucet_conformance::assert_bookmark_roundtrip as local;
                #[test]
                fn proof() {
                    faucet_conformance::assert_bookmark_roundtrip();
                    local();
                }
            }
        "#;
        assert!(linux(source, &[]).unwrap().is_empty());
    }

    #[test]
    fn checks_file_item_statement_and_conditional_ignored_attributes() {
        let source = r#"
            #![cfg(all(test, not(target_os = "windows")))]
            use faucet_conformance as conf;
            #[cfg(feature = "sql")]
            #[cfg_attr(not(feature = "enabled"), ignore = "fixture unavailable")]
            #[tokio::test]
            async fn proof() {
                #[cfg(feature = "statement")]
                conf::assert_schema_evolution_effective().await;
                #[cfg(not(unix))]
                let _ = conf::assert_cancellation_flushes().await;
                #[cfg_attr(unix, cfg(feature = "other"))]
                { conf::assert_batch_atomicity_truthful(); }
                conf::assert_idempotent_replay().await;
            }
            #[test]
            #[ignore]
            fn ignored() { conf::assert_bookmark_roundtrip(); }
            #[cfg(target_os = "windows")]
            mod unavailable {
                #[test]
                fn proof() { faucet_conformance::assert_sink_call_deadline(); }
            }
        "#;
        assert!(linux(source, &["sql"]).unwrap().is_empty());
        assert!(linux(source, &["enabled"]).unwrap().is_empty());
        assert_eq!(
            linux(source, &["sql", "enabled", "statement"]).unwrap(),
            [
                "assert_idempotent_replay",
                "assert_schema_evolution_effective"
            ]
            .map(str::to_owned)
            .into()
        );
        let excluded_file = format!("#![cfg(windows)]\n{source}");
        assert!(
            linux(&excluded_file, &["sql", "enabled"])
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn unresolved_cfg_fails_with_an_explicit_error() {
        let source = r#"
            #[cfg(any(windows, custom_runner))]
            #[test]
            fn proof() { faucet_conformance::assert_source_call_deadline(); }
        "#;
        assert!(
            linux(source, &[])
                .unwrap_err()
                .to_string()
                .contains("unknown conformance cfg")
        );
        let inactive = source.replace("any", "all");
        assert!(linux(&inactive, &[]).unwrap().is_empty());
    }
}
