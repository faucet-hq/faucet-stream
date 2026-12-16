use crate::error::FaucetError;
use apache_avro::Schema;
use apache_avro::schema::{NamesRef, NamespaceRef, RecordField, RecordSchema, ResolvedSchema};
use std::collections::HashSet;

const MAX_COMPARISONS: usize = 65_536;
const MAX_DEPTH: usize = 128;

pub(super) fn check(writer: &Schema, reader: &Schema) -> Result<(), FaucetError> {
    if writer == reader {
        return Ok(());
    }
    let reader_refs = ResolvedSchema::new(reader).map_err(resolve_error)?;
    let writer_refs = ResolvedSchema::new(writer).map_err(resolve_error)?;
    AvroComparison {
        reader_refs: reader_refs.get_names(),
        writer_refs: writer_refs.get_names(),
        seen_records: HashSet::new(),
        comparisons: 0,
    }
    .visit(
        SchemaNode::root(writer),
        SchemaNode::root(reader),
        "",
        false,
        0,
    )
}

fn resolve_error(error: apache_avro::Error) -> FaucetError {
    FaucetError::Source(format!("cannot compare the Avro schemas: {error}"))
}

fn field_loss(path: &str) -> FaucetError {
    FaucetError::Source(format!(
        "Avro field `{path}` could be dropped by the inferred reader schema. \
         Set `avro.schema` to a reader schema that includes it"
    ))
}

fn field_named<'a>(record: &'a RecordSchema, name: &str) -> Option<&'a RecordField> {
    let field = &record.fields[*record.lookup.get(name)?];
    if field.name == name {
        Some(field)
    } else {
        record.fields.iter().find(|field| field.name == name)
    }
}

#[derive(Clone, Copy)]
struct SchemaNode<'a> {
    schema: &'a Schema,
    namespace: NamespaceRef<'a>,
}

impl<'a> SchemaNode<'a> {
    fn root(schema: &'a Schema) -> Self {
        Self {
            schema,
            namespace: schema.namespace(),
        }
    }

    fn child(self, schema: &'a Schema) -> Self {
        Self {
            schema,
            namespace: schema.namespace().or(self.namespace),
        }
    }

    fn resolve(self, refs: &NamesRef<'a>) -> Result<Self, FaucetError> {
        let Schema::Ref { name } = self.schema else {
            return Ok(self);
        };
        let name = name.fully_qualified_name(self.namespace);
        refs.get(name.as_ref())
            .map(|schema| self.child(schema))
            .ok_or_else(|| FaucetError::Source(format!("unresolved Avro schema reference {name}")))
    }
}

struct AvroComparison<'a> {
    reader_refs: &'a NamesRef<'a>,
    writer_refs: &'a NamesRef<'a>,
    seen_records: HashSet<(*const Schema, *const Schema)>,
    comparisons: usize,
}

impl<'a> AvroComparison<'a> {
    fn visit(
        &mut self,
        writer: SchemaNode<'a>,
        reader: SchemaNode<'a>,
        path: &str,
        reader_union_branch: bool,
        depth: usize,
    ) -> Result<(), FaucetError> {
        self.comparisons += 1;
        if self.comparisons > MAX_COMPARISONS || depth > MAX_DEPTH {
            return Err(FaucetError::Source(
                "inferred Avro schema comparison exceeded its limit. Set `avro.schema` explicitly"
                    .into(),
            ));
        }
        let writer = writer.resolve(self.writer_refs)?;
        let reader = reader.resolve(self.reader_refs)?;
        let next = depth + 1;

        match (writer.schema, reader.schema) {
            (Schema::Union(union), _) => {
                for schema in union.variants() {
                    self.visit(
                        writer.child(schema),
                        reader,
                        path,
                        reader_union_branch,
                        next,
                    )?;
                }
            }
            (_, Schema::Union(union)) => {
                for schema in union.variants() {
                    let branch = reader.child(schema).resolve(self.reader_refs)?;
                    self.visit(writer, branch, path, true, next)?;
                    if matches!(
                        writer.schema,
                        Schema::Record(_) | Schema::Map(_) | Schema::Array(_)
                    ) && always_resolves(
                        writer.schema,
                        branch.schema,
                        next,
                        &mut self.comparisons,
                    ) {
                        break;
                    }
                }
            }
            (Schema::Record(w), Schema::Record(r)) => {
                if reader_union_branch
                    && r.fields.iter().any(|field| {
                        field_named(w, &field.name).map_or_else(
                            || field.default.is_none(),
                            |writer| cannot_resolve(&writer.schema, &field.schema),
                        )
                    })
                {
                    return Ok(());
                }
                if self.seen_records.insert((
                    std::ptr::from_ref(writer.schema),
                    std::ptr::from_ref(reader.schema),
                )) {
                    for field in &w.fields {
                        let field_path = if path.is_empty() {
                            field.name.clone()
                        } else {
                            format!("{path}.{}", field.name)
                        };
                        let Some(reader_field) = field_named(r, &field.name) else {
                            return Err(field_loss(&field_path));
                        };
                        self.visit(
                            writer.child(&field.schema),
                            reader.child(&reader_field.schema),
                            &field_path,
                            false,
                            next,
                        )?;
                    }
                }
            }
            (Schema::Array(w), Schema::Array(r)) => {
                self.visit(
                    writer.child(&w.items),
                    reader.child(&r.items),
                    &format!("{path}[]"),
                    false,
                    next,
                )?;
            }
            (Schema::Map(w), Schema::Map(r)) => {
                self.visit(
                    writer.child(&w.types),
                    reader.child(&r.types),
                    &format!("{path}{{}}"),
                    false,
                    next,
                )?;
            }
            (Schema::Map(_), Schema::Record(_)) => return Err(field_loss(&format!("{path}{{}}"))),
            _ => {}
        }
        Ok(())
    }
}

fn cannot_resolve(writer: &Schema, reader: &Schema) -> bool {
    matches!(
        (writer, reader),
        (
            Schema::Null
                | Schema::Boolean
                | Schema::Int
                | Schema::Long
                | Schema::Float
                | Schema::Double,
            Schema::String
        )
    )
}

fn always_resolves(
    writer: &Schema,
    reader: &Schema,
    depth: usize,
    comparisons: &mut usize,
) -> bool {
    *comparisons += 1;
    if *comparisons > MAX_COMPARISONS || depth > MAX_DEPTH {
        return false;
    }
    let next = depth + 1;
    match (writer, reader) {
        (Schema::Null, Schema::Null)
        | (Schema::Boolean, Schema::Boolean)
        | (Schema::Int, Schema::Int | Schema::Long | Schema::Float | Schema::Double)
        | (Schema::Long, Schema::Long | Schema::Float | Schema::Double)
        | (Schema::Float, Schema::Float | Schema::Double)
        | (Schema::Double, Schema::Double)
        | (Schema::String, Schema::String | Schema::Bytes)
        | (Schema::Bytes, Schema::Bytes) => true,
        (Schema::Array(w), Schema::Array(r)) => {
            always_resolves(&w.items, &r.items, next, comparisons)
        }
        (Schema::Map(w), Schema::Map(r)) => always_resolves(&w.types, &r.types, next, comparisons),
        (Schema::Record(w), Schema::Record(r)) => r.fields.iter().all(|f| {
            field_named(w, &f.name)
                .is_some_and(|w| always_resolves(&w.schema, &f.schema, next, comparisons))
        }),
        (Schema::Union(w), Schema::Union(r)) => {
            let w = w.variants();
            let r = r.variants();
            w.len() <= r.len()
                && w.iter()
                    .zip(r)
                    .all(|(w, r)| always_resolves(w, r, next, comparisons))
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schema(json: &str) -> Schema {
        Schema::parse_str(json).unwrap()
    }

    #[test]
    fn unresolved_writer_names_are_rejected() {
        let writer = Schema::Ref {
            name: apache_avro::schema::Name::new("Missing").unwrap(),
        };
        let error = check(&writer, &Schema::Null).unwrap_err().to_string();
        assert!(error.contains("cannot compare the Avro schemas"), "{error}");
        let names = NamesRef::new();
        let error = SchemaNode::root(&writer).resolve(&names).err().unwrap();
        assert!(error.to_string().contains("Missing"));
    }

    #[test]
    fn comparison_and_union_proofs_stop_at_the_nesting_limit() {
        let nested = |item| (0..=MAX_DEPTH).fold(item, |s, _| Schema::array(s).build());
        let writer = nested(Schema::Int);
        let reader = nested(Schema::Long);
        let error = check(&writer, &reader).unwrap_err().to_string();
        assert!(error.contains("exceeded its limit"), "{error}");
        assert!(!always_resolves(&reader, &reader, 0, &mut 0));
    }

    #[test]
    fn recursive_records_are_compared_in_their_own_namespaces() {
        let writer = schema(
            r#"{"type":"record","name":"example.Root","fields":[
            {"name":"head","type":{"type":"record","name":"Node","fields":[
                {"name":"next","type":["null","Node"],"default":null},
                {"name":"value","type":"int"}
            ]}},
            {"name":"another","type":"Node"}
        ]}"#,
        );
        let wider_reader = schema(
            r#"{"type":"record","name":"example.Root","fields":[
            {"name":"head","type":{"type":"record","name":"Node","fields":[
                {"name":"value","type":"long"},
                {"name":"next","type":["Node","null"],"default":null},
                {"name":"label","type":"string","default":""}
            ]}},
            {"name":"another","type":"Node"}
        ]}"#,
        );
        check(&writer, &wider_reader).unwrap();
        let error = check(&wider_reader, &writer).unwrap_err().to_string();
        assert!(error.contains("head.label"), "{error}");
    }

    #[test]
    fn an_earlier_compatible_union_record_can_drop_fields() {
        let writer = schema(
            r#"{"type":"record","name":"Root","fields":[
            {"name":"item","type":{"type":"record","name":"Full","fields":[
                {"name":"id","type":"long"},{"name":"value","type":"string"}
            ]}}
        ]}"#,
        );
        let reader = schema(
            r#"{"type":"record","name":"Root","fields":[
            {"name":"item","type":[
                {"type":"record","name":"Short","fields":[{"name":"id","type":"long"}]},
                {"type":"record","name":"Full","fields":[
                    {"name":"id","type":"long"},{"name":"value","type":"string"}
                ]}
            ]}
        ]}"#,
        );
        let error = check(&writer, &reader).unwrap_err().to_string();
        assert!(error.contains("item.value"), "{error}");
    }

    #[test]
    fn an_inapplicable_union_record_does_not_prevent_resolution() {
        let writer =
            schema(r#"{"type":"record","name":"A","fields":[{"name":"id","type":"int"}]}"#);
        let reader = schema(
            r#"[
            {"type":"record","name":"B","fields":[{"name":"label","type":"string"}]},
            {"type":"record","name":"A","fields":[{"name":"id","type":"long"}]}
        ]"#,
        );
        check(&writer, &reader).unwrap();
    }

    #[test]
    fn a_union_record_with_an_unreadable_field_cannot_drop_other_fields() {
        let writer = schema(
            r#"{"type":"record","name":"Full","fields":[
                {"name":"id","type":"long"},{"name":"value","type":"string"}
            ]}"#,
        );
        let reader = schema(
            r#"[
                {"type":"record","name":"Short","fields":[{"name":"id","type":"string"}]},
                {"type":"record","name":"Full","fields":[
                    {"name":"id","type":"long"},{"name":"value","type":"string"}
                ]}
            ]"#,
        );
        let raw = apache_avro::types::Value::Record(vec![
            ("id".into(), apache_avro::types::Value::Long(1)),
            (
                "value".into(),
                apache_avro::types::Value::String("keep".into()),
            ),
        ]);
        assert_eq!(
            raw.clone().resolve(&reader).unwrap(),
            apache_avro::types::Value::Union(1, Box::new(raw)),
        );
        check(&writer, &reader).unwrap();
    }

    #[test]
    fn a_defaulted_alias_does_not_preserve_the_original_field() {
        let writer =
            schema(r#"{"type":"record","name":"R","fields":[{"name":"id","type":"int"}]}"#);
        let reader = schema(
            r#"{"type":"record","name":"R","fields":[
            {"name":"other","aliases":["id"],"type":"int","default":0}
        ]}"#,
        );
        let error = check(&writer, &reader).unwrap_err().to_string();
        assert!(error.contains("`id`"), "{error}");
    }

    #[test]
    fn a_guaranteed_union_branch_excludes_later_projections() {
        let writer = schema(r#"{"type":"map","values":"int"}"#);
        let reader = schema(
            r#"[
            {"type":"map","values":"long"},
            {"type":"record","name":"Empty","fields":[]}
        ]"#,
        );
        check(&writer, &reader).unwrap();
        let writer = schema(
            r#"{"type":"record","name":"Kept","fields":[
            {"name":"values","type":{"type":"array","items":["null","long"]}}
        ]}"#,
        );
        let reader = schema(
            r#"[
            {"type":"record","name":"Kept","fields":[
                {"name":"values","type":{"type":"array","items":["null","long"]}}
            ]},
            {"type":"record","name":"Empty","fields":[]}
        ]"#,
        );
        check(&writer, &reader).unwrap();
    }

    #[test]
    fn map_keys_and_fields_in_map_values_are_never_dropped() {
        let writer = schema(
            r#"{"type":"map","values":{
            "type":"record","name":"Item","fields":[{"name":"id","type":"int"}]
        }}"#,
        );
        let reader =
            schema(r#"{"type":"map","values":{"type":"record","name":"Item","fields":[]}}"#);
        let error = check(&writer, &reader).unwrap_err().to_string();
        assert!(error.contains("`{}.id`"), "{error}");

        let reader = schema(r#"{"type":"record","name":"Empty","fields":[]}"#);
        let error = check(&writer, &reader).unwrap_err().to_string();
        assert!(error.contains("`{}`"), "{error}");
    }
}
