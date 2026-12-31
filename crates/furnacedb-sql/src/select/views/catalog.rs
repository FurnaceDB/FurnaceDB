//! `sql_catalog` and `sql_indexes` view producers (transaction-aware).

use crate::error::Result;
use crate::exec::SQL;
use crate::scope::Scope;
use crate::value::{decode_schema, render_literal, TableSchema, CATALOG_PFX};
use crate::vec_glue;

use super::{push_int, push_null, push_text};

pub(super) fn catalog_rows(sql: &mut SQL, alias: &str) -> Result<Vec<Scope>> {
    let kvs = sql.s_scan(CATALOG_PFX)?;
    let mut out: Vec<Scope> = Vec::with_capacity(kvs.len());
    for entry in &kvs {
        if !entry.key.starts_with(CATALOG_PFX) {
            continue;
        }
        let tname = String::from_utf8_lossy(&entry.key[CATALOG_PFX.len()..]).into_owned();
        let Ok(schema) = decode_schema(&tname, &entry.value) else {
            continue;
        };
        let sql_text = render_create(&schema)?;
        let mut blist = Vec::with_capacity(2);
        push_text(&mut blist, alias, "name", &tname);
        push_text(&mut blist, alias, "sql", &sql_text);
        out.push(Scope { bindings: blist });
    }
    Ok(out)
}

pub(super) fn index_rows(sql: &mut SQL, alias: &str) -> Result<Vec<Scope>> {
    let kvs = sql.s_scan(CATALOG_PFX)?;
    let mut out: Vec<Scope> = Vec::new();
    for entry in &kvs {
        if !entry.key.starts_with(CATALOG_PFX) {
            continue;
        }
        let tname = String::from_utf8_lossy(&entry.key[CATALOG_PFX.len()..]).into_owned();
        let Ok(schema) = decode_schema(&tname, &entry.value) else {
            continue;
        };
        for idx in &schema.indexes {
            let colcsv = idx.cols.join(",");
            let mut blist = Vec::with_capacity(9);
            push_text(&mut blist, alias, "name", &idx.name);
            push_text(&mut blist, alias, "tbl", &tname);
            push_int(
                &mut blist,
                alias,
                "is_unique",
                if idx.unique { 1 } else { 0 },
            );
            push_text(&mut blist, alias, "cols", &colcsv);
            if let Some(vd) = &idx.vector {
                push_text(&mut blist, alias, "kind", "ivf");
                push_text(
                    &mut blist,
                    alias,
                    "vmetric",
                    vec_glue::metric_name(vd.metric),
                );
                push_int(&mut blist, alias, "vlists", vd.lists as i64);
                push_int(&mut blist, alias, "vnprobe", vd.nprobe as i64);
                push_text(&mut blist, alias, "vquant", vec_glue::quant_name(vd.quant));
            } else {
                push_text(&mut blist, alias, "kind", "btree");
                push_null(&mut blist, alias, "vmetric");
                push_null(&mut blist, alias, "vlists");
                push_null(&mut blist, alias, "vnprobe");
                push_null(&mut blist, alias, "vquant");
            }
            out.push(Scope { bindings: blist });
        }
    }
    Ok(out)
}

fn render_create(schema: &TableSchema) -> Result<String> {
    let mut b = String::new();
    b.push_str("CREATE TABLE ");
    b.push_str(&schema.name);
    b.push_str(" (");
    for (i, c) in schema.cols.iter().enumerate() {
        if i > 0 {
            b.push_str(", ");
        }
        b.push_str(&c.name);
        b.push(' ');
        match c.ctype {
            crate::parse::ColType::Integer => b.push_str("INTEGER"),
            crate::parse::ColType::Real => b.push_str("REAL"),
            crate::parse::ColType::Text => b.push_str("TEXT"),
            crate::parse::ColType::Blob => b.push_str("BLOB"),
            crate::parse::ColType::Vector => b.push_str("VECTOR"),
        }
        if c.ctype == crate::parse::ColType::Vector {
            b.push('(');
            b.push_str(&c.vec_dims.to_string());
            b.push(')');
        }
        if c.pk {
            b.push_str(" PRIMARY KEY");
        }
        if c.not_null && !c.pk {
            b.push_str(" NOT NULL");
        }
        if let Some(def) = &c.default {
            b.push_str(" DEFAULT ");
            b.push_str(&render_literal(def)?);
        }
    }
    b.push(')');
    Ok(b)
}
