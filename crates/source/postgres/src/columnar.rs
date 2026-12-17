use crate::plan::{DecodeKind, DecodePlan};
use crate::stream::JsonContext;
use arrow::array::{
    Array, ArrayRef, BooleanBuilder, Float64Builder, Int64Builder, NullArray, RecordBatch,
    StringBuilder,
};
use arrow::datatypes::{Field, Schema};
use faucet_core::columnar::ColumnarPage;
use faucet_core::{FaucetError, Value};
use sqlx::postgres::PgRow;
use sqlx::{Row, ValueRef};
use std::sync::Arc;

enum Column {
    Bool(BooleanBuilder),
    Int(Int64Builder),
    Float(Float64Builder),
    Text(StringBuilder),
}

impl Column {
    fn for_kind(kind: DecodeKind, capacity: usize) -> Option<Self> {
        Some(match kind {
            DecodeKind::Json { .. } | DecodeKind::Probe => return None,
            DecodeKind::Bool => Self::Bool(BooleanBuilder::with_capacity(capacity)),
            DecodeKind::Int2 | DecodeKind::Int4 | DecodeKind::Int8 => {
                Self::Int(Int64Builder::with_capacity(capacity))
            }
            DecodeKind::Float4 | DecodeKind::Float8 => {
                Self::Float(Float64Builder::with_capacity(capacity))
            }
            _ => Self::Text(StringBuilder::with_capacity(capacity, capacity)),
        })
    }

    fn append(&mut self, name: &str, value: Value) -> Result<(), FaucetError> {
        match (self, value) {
            (Self::Bool(b), Value::Bool(v)) => b.append_value(v),
            (Self::Int(b), Value::Number(v)) if v.is_i64() => b.append_option(v.as_i64()),
            (Self::Float(b), Value::Number(v)) if v.is_f64() => b.append_option(v.as_f64()),
            (Self::Text(b), Value::String(v)) => Self::append_text(b, name, &v)?,
            (Self::Bool(b), Value::Null) => b.append_null(),
            (Self::Int(b), Value::Null) => b.append_null(),
            (Self::Float(b), Value::Null) => b.append_null(),
            (Self::Text(b), Value::Null) => b.append_null(),
            _ => {
                return Err(FaucetError::Source(format!(
                    "PostgreSQL column {name:?} changed its scalar representation during the read"
                )));
            }
        }
        Ok(())
    }

    fn append_text(
        builder: &mut StringBuilder,
        name: &str,
        value: &str,
    ) -> Result<(), FaucetError> {
        if builder.values_slice().len().saturating_add(value.len()) > i32::MAX as usize {
            return Err(FaucetError::Source(format!(
                "PostgreSQL column {name:?} exceeds the maximum Arrow string size per page"
            )));
        }
        builder.append_value(value);
        Ok(())
    }

    fn finish(&mut self) -> ArrayRef {
        let array: ArrayRef = match self {
            Self::Bool(b) => Arc::new(b.finish()),
            Self::Int(b) => Arc::new(b.finish()),
            Self::Float(b) => Arc::new(b.finish()),
            Self::Text(b) => Arc::new(b.finish()),
        };
        if array.null_count() == array.len() {
            Arc::new(NullArray::new(array.len()))
        } else {
            array
        }
    }
}

pub(crate) struct ScalarPage {
    plan: DecodePlan,
    builders: Vec<Column>,
    rows: usize,
}

impl ScalarPage {
    pub(crate) fn new(plan: DecodePlan, capacity: usize) -> Option<Self> {
        if plan.columns().is_empty()
            || plan
                .columns()
                .iter()
                .any(|column| matches!(column.kind, DecodeKind::Json { .. } | DecodeKind::Probe))
        {
            return None;
        }
        let capacity = capacity.min(1024);
        let builders = plan
            .columns()
            .iter()
            .map(|column| Column::for_kind(column.kind, capacity))
            .collect::<Option<_>>()?;
        Some(Self {
            plan,
            builders,
            rows: 0,
        })
    }

    pub(crate) fn push(&mut self, row: &PgRow, json: &JsonContext<'_>) -> Result<(), FaucetError> {
        if !self.plan.matches(row) {
            return Err(FaucetError::Source(
                "PostgreSQL result columns changed during a scalar batch read".into(),
            ));
        }
        for (idx, (column, builder)) in self
            .plan
            .columns()
            .iter()
            .zip(&mut self.builders)
            .enumerate()
        {
            if let (
                Column::Text(text),
                DecodeKind::Text {
                    decimal: false,
                    time: false,
                },
            ) = (&mut *builder, column.kind)
                && let Ok(raw) = row.try_get_raw(idx)
            {
                if raw.is_null() {
                    text.append_null();
                    continue;
                }
                if let Ok(value) = raw.as_str() {
                    Column::append_text(text, &column.name, value)?;
                    continue;
                }
            }
            builder.append(&column.name, column.decode(row, idx, json)?)?;
        }
        self.rows += 1;
        Ok(())
    }

    pub(crate) fn len(&self) -> usize {
        self.rows
    }

    pub(crate) fn finish(&mut self) -> Result<ColumnarPage, FaucetError> {
        let arrays: Vec<_> = self.builders.iter_mut().map(Column::finish).collect();
        let fields: Vec<_> = self
            .plan
            .columns()
            .iter()
            .zip(&arrays)
            .map(|(column, array)| Field::new(&column.name, array.data_type().clone(), true))
            .collect();
        self.rows = 0;
        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
            .map(|batch| ColumnarPage::new(batch, None))
            .map_err(|e| FaucetError::Source(format!("PostgreSQL scalar batch: {e}")))
    }
}
