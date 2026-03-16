//! Filter expression building logic
//!
//! Converts Filter structs into Polars Expr for query execution.

use super::{Filter, FilterOperator};
use polars::prelude::*;

/// Apply a slice of filters to a LazyFrame, returning the filtered LazyFrame
pub fn apply_filters(lf: LazyFrame, filters: &[Filter], schema: &Schema) -> LazyFrame {
    let mut active_lf = lf;
    for filter in filters {
        if !filter.enabled {
            continue;
        }
        if let Some(expr) = filter.to_expr(schema) {
            active_lf = active_lf.filter(expr);
        }
    }
    active_lf
}

/// Build a filter expression from a Filter (convenience wrapper)
pub fn build_filter_expr(filter: &Filter, schema: &Schema) -> Option<Expr> {
    filter.to_expr(schema)
}

/// Create a typed literal for comparison based on the column's data type
#[inline]
fn literal_for_dtype(dtype: &DataType, raw: &str) -> Option<Expr> {
    match dtype {
        DataType::Int64 | DataType::Int32 | DataType::Int16 | DataType::Int8 => {
            raw.parse::<i64>().ok().map(lit)
        }
        DataType::UInt64 | DataType::UInt32 | DataType::UInt16 | DataType::UInt8 => {
            raw.parse::<u64>().ok().map(lit)
        }
        DataType::Float64 | DataType::Float32 => raw.parse::<f64>().ok().map(lit),
        DataType::Boolean => raw.parse::<bool>().ok().map(lit),
        DataType::Date
        | DataType::Time
        | DataType::Duration(_)
        | DataType::Datetime(_, _)
        | DataType::String => Some(lit(raw.to_string()).cast(dtype.clone())),
        _ => Some(lit(raw.to_string())),
    }
}

/// Apply a comparison operator to two expressions
#[inline]
fn apply_cmp(op: FilterOperator, left: Expr, right: Expr) -> Expr {
    match op {
        FilterOperator::Eq => left.eq(right),
        FilterOperator::Neq => left.neq(right),
        FilterOperator::Gt => left.gt(right),
        FilterOperator::Lt => left.lt(right),
        FilterOperator::Gte => left.gt_eq(right),
        FilterOperator::Lte => left.lt_eq(right),
        _ => left.eq(right),
    }
}

impl Filter {
    /// Convert this filter into a Polars expression for use in LazyFrame.filter()
    pub fn to_expr(&self, schema: &Schema) -> Option<Expr> {
        let col_name = self.column.as_str();
        let op = self.operator;
        let raw = self.value.as_str();
        let dtype = schema.get(col_name).cloned();

        // Handle explicit null filters
        if raw.eq_ignore_ascii_case("null") || op.is_null_predicate() {
            return Some(match op {
                FilterOperator::IsNull | FilterOperator::Eq => col(col_name).is_null(),
                FilterOperator::IsNotNull | FilterOperator::Neq => col(col_name).is_not_null(),
                _ => col(col_name).is_null(),
            });
        }

        // String-like predicates (contains, starts_with, ends_with)
        if op.is_string_predicate() {
            let lit_str = lit(raw.to_string());
            let base_col = match dtype {
                Some(DataType::String) => col(col_name),
                _ => col(col_name).cast(DataType::String),
            };
            let expr = match op {
                FilterOperator::Contains | FilterOperator::NotContains => {
                    base_col.str().contains_literal(lit_str)
                }
                FilterOperator::StartsWith => base_col.str().starts_with(lit_str.clone()),
                FilterOperator::EndsWith => base_col.str().ends_with(lit_str.clone()),
                _ => unreachable!(),
            };
            return Some(if op.invert_result() { expr.not() } else { expr });
        }

        // Generic comparisons using typed literal
        match dtype {
            Some(ref dt) => match literal_for_dtype(dt, raw) {
                Some(litv) => Some(apply_cmp(op, col(col_name), litv)),
                None => {
                    // Fallback: compare as string
                    Some(apply_cmp(
                        op,
                        col(col_name).cast(DataType::String),
                        lit(raw.to_string()),
                    ))
                }
            },
            None => Some(apply_cmp(
                op,
                col(col_name).cast(DataType::String),
                lit(raw.to_string()),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::filter::{Filter, FilterOperator};

    #[test]
    fn test_apply_simple_filter() {
        let df = df!(
            "id" => &[1, 2, 3, 4, 5],
            "val" => &["a", "b", "c", "d", "e"]
        )
        .unwrap();
        let schema = df.schema();
        let lf = df.lazy();

        let filter = Filter {
            id: "1".to_string(),
            column: "id".to_string(),
            value: "3".to_string(),
            operator: FilterOperator::Gt,
            enabled: true,
        };

        let filtered_lf = apply_filters(lf, &[filter], &schema);
        let res = filtered_lf.collect().unwrap();
        assert_eq!(res.height(), 2); // 4, 5

        // Polars DataFrame get_column -> Series
        let ids = res.column("id").unwrap().i32().unwrap();
        assert!(ids.into_iter().any(|x| x == Some(4)));
        assert!(ids.into_iter().any(|x| x == Some(5)));
    }

    #[test]
    fn test_apply_string_filter() {
        let df = df!(
            "name" => &["Alice", "Bob", "Charlie"]
        )
        .unwrap();
        let schema = df.schema();
        let lf = df.lazy();

        let filter = Filter {
            id: "1".to_string(),
            column: "name".to_string(),
            value: "li".to_string(),
            operator: FilterOperator::Contains,
            enabled: true,
        };

        let filtered_lf = apply_filters(lf, &[filter], &schema);
        let res = filtered_lf.collect().unwrap();
        assert_eq!(res.height(), 2); // Alice, Charlie
    }

    #[test]
    fn test_apply_null_filter() {
        let df = df!(
            "opt" => &[Some(1), None, Some(3)]
        )
        .unwrap();
        let schema = df.schema();
        let lf = df.lazy();

        let filter = Filter {
            id: "1".to_string(),
            column: "opt".to_string(),
            value: "".to_string(), // Value ignored for is_null
            operator: FilterOperator::IsNull,
            enabled: true,
        };

        let filtered_lf = apply_filters(lf, &[filter], &schema);
        let res = filtered_lf.collect().unwrap();
        assert_eq!(res.height(), 1);
    }

    #[test]
    fn test_disabled_filter() {
        let df = df!("A" => &[1, 2, 3]).unwrap();
        let schema = df.schema();
        let lf = df.lazy();

        let filter = Filter {
            id: "1".to_string(),
            column: "A".to_string(),
            value: "10".to_string(),
            operator: FilterOperator::Gt,
            enabled: false,
        };

        let filtered_lf = apply_filters(lf, &[filter], &schema);
        let res = filtered_lf.collect().unwrap();
        assert_eq!(res.height(), 3);
    }
}
