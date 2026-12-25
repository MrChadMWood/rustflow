//! Observed schemas (G-05): the field names and types an encoded value
//! states about itself, read from its metadata alone.
//!
//! The worker observes each output it encodes with the default registry,
//! right after encoding and before placement, when the attempt's
//! `generate.observed-schema` setting is on ([`crate::generation`]):
//!
//! - an `arrow/1` value is an Arrow IPC stream. [`observe`] reads its schema
//!   message (field names, types, nullability, nested fields) and the
//!   `length` of each record batch message, and skips every message body
//!   by its stated length: no buffer is read, so no cell value is;
//! - an `npy/1` value is an npy file. [`observe`] reads its header: the
//!   dtype and the shape. The array data is never read.
//!
//! `value/1`, `json`, `pickle` and custom codecs record nothing. A value
//! whose metadata does not parse within the bounds below records nothing
//! either; the value itself is stored as encoded.
//!
//! The completion records the schema once per [`Observed::digest`] (an
//! `observed_schema` row) and links each output to it with its counts (an
//! `output_schema` row). The digest is of the canonical schema text
//! ([`Observed::body`]): names and types, never a count or a value, so the
//! same schema with more rows keeps its digest and a changed column type
//! gets another. The outcome digest does not cover the observation: it is
//! a function of the encoded bytes, which the outcome digest already
//! covers.

use flow_model::identity::blob_digest;
use flow_store_api::{AcceptanceRow, Mutation, ObservedSchemaRow, OutputSchemaRow};
use serde_json::{Value as Json, json};

pub const ARROW_TAG: &[u8] = b"\0rustflow:arrow/1\0";
pub const NPY_TAG: &[u8] = b"\0rustflow:npy/1\0";
/// Fields of one schema, nested fields included.
pub const MAX_FIELDS: usize = 4096;
/// Nesting depth of one field.
pub const MAX_DEPTH: usize = 64;
/// UTF-8 bytes of one field name or dtype.
pub const MAX_NAME_BYTES: usize = 1024;
/// UTF-8 bytes of one canonical schema text, and of one type name in it.
pub const MAX_BODY_BYTES: usize = 256 * 1024;
/// Dimensions of one npy shape.
pub const MAX_DIMS: usize = 64;
const DOMAIN: &str = "rustflow/observed-schema/v1\0";

/// One field of an Arrow schema. `data_type` is the Arrow type name
/// (`int64`, `large_string`, `timestamp[us, tz=UTC]`, `list<item: int64>`);
/// a nested type also lists its child `fields`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Field {
    pub name: String,
    pub data_type: String,
    pub nullable: bool,
    pub fields: Vec<Field>,
}

/// What one encoded value states about itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Observed {
    /// An `arrow/1` value: its schema and the rows its record batches state.
    Arrow { fields: Vec<Field>, rows: i64 },
    /// An `npy/1` value: its dtype (the npy `descr`) and shape.
    Npy { dtype: String, shape: Vec<u64> },
}

/// The observation of one encoded default-registry value, or `None` for any
/// other value and for metadata that does not parse within the bounds.
pub fn observe(bytes: &[u8]) -> Option<Observed> {
    if let Some(rest) = bytes.strip_prefix(ARROW_TAG) {
        // One byte names the Python kind the value decodes to.
        let observed = arrow(rest.get(1..)?).ok()?;
        return observed.is_well_formed().then_some(observed);
    }
    if let Some(rest) = bytes.strip_prefix(NPY_TAG) {
        let observed = npy(rest)?;
        return observed.is_well_formed().then_some(observed);
    }
    None
}

impl Observed {
    pub fn format(&self) -> &'static str {
        match self {
            Self::Arrow { .. } => "arrow/1",
            Self::Npy { .. } => "npy/1",
        }
    }

    /// The canonical schema text: names and types, without counts.
    pub fn body(&self) -> String {
        let value = match self {
            Self::Arrow { fields, .. } => {
                json!({"format": self.format(), "fields": fields_json(fields)})
            }
            Self::Npy { dtype, .. } => json!({"format": self.format(), "dtype": dtype}),
        };
        value.to_string()
    }

    /// The digest the schema is stored and shared by.
    pub fn digest(&self) -> String {
        schema_digest(&self.body())
    }

    /// The rows an Arrow value's record batches state.
    pub fn rows(&self) -> Option<i64> {
        match self {
            Self::Arrow { rows, .. } => Some(*rows),
            Self::Npy { .. } => None,
        }
    }

    /// An npy value's shape as a JSON array.
    pub fn shape(&self) -> Option<String> {
        match self {
            Self::Arrow { .. } => None,
            Self::Npy { shape, .. } => Some(Json::from(shape.clone()).to_string()),
        }
    }

    /// Within every bound; what a completion accepts.
    pub fn is_well_formed(&self) -> bool {
        fn fields_ok(fields: &[Field], depth: usize, count: &mut usize) -> bool {
            fields.iter().all(|field| {
                *count += 1;
                *count <= MAX_FIELDS
                    && depth < MAX_DEPTH
                    && field.name.len() <= MAX_NAME_BYTES
                    && !field.data_type.is_empty()
                    && field.data_type.len() <= MAX_BODY_BYTES
                    && fields_ok(&field.fields, depth + 1, count)
            })
        }
        let shaped = match self {
            Self::Arrow { fields, rows } => *rows >= 0 && fields_ok(fields, 0, &mut 0),
            Self::Npy { dtype, shape } => {
                !dtype.is_empty()
                    && dtype.len() <= MAX_NAME_BYTES
                    && dtype.bytes().all(|b| b.is_ascii_graphic())
                    && shape.len() <= MAX_DIMS
                    && shape.iter().all(|dim| i64::try_from(*dim).is_ok())
            }
        };
        shaped && self.body().len() <= MAX_BODY_BYTES
    }

    /// The rows an accepted output of `acceptance` stores for this
    /// observation: its schema (kept when already stored) and the link.
    pub fn records(&self, acceptance: &AcceptanceRow, slot: &str) -> [Mutation; 2] {
        let body = self.body();
        let digest = schema_digest(&body);
        [
            Mutation::InsertObservedSchema(ObservedSchemaRow {
                digest: digest.clone(),
                format: self.format().to_owned(),
                body,
            }),
            Mutation::InsertOutputSchema(OutputSchemaRow {
                commit: acceptance.commit.clone(),
                slot: slot.to_owned(),
                run: acceptance.invocation.run.clone(),
                task: acceptance.invocation.task.clone(),
                schema: digest,
                rows: self.rows(),
                shape: self.shape(),
            }),
        ]
    }
}

fn schema_digest(body: &str) -> String {
    blob_digest(format!("{DOMAIN}{body}").as_bytes())
}

fn fields_json(fields: &[Field]) -> Json {
    Json::Array(
        fields
            .iter()
            .map(|field| {
                let mut value = json!({
                    "name": field.name,
                    "type": field.data_type,
                    "nullable": field.nullable,
                });
                if !field.fields.is_empty() {
                    value["fields"] = fields_json(&field.fields);
                }
                value
            })
            .collect(),
    )
}

/// The observed-schema rows of an accepted success's outputs: one schema
/// row per distinct digest, one link per observed output.
pub fn records(acceptance: &AcceptanceRow, outputs: &[crate::Output]) -> Vec<Mutation> {
    let mut mutations = Vec::new();
    let mut digests: Vec<String> = Vec::new();
    for output in outputs {
        let Some(observed) = &output.observed else {
            continue;
        };
        let [schema, link] = observed.records(acceptance, &output.slot);
        if let Mutation::InsertObservedSchema(row) = &schema
            && !digests.contains(&row.digest)
        {
            digests.push(row.digest.clone());
            mutations.push(schema);
        }
        mutations.push(link);
    }
    mutations
}

// --- Arrow IPC stream metadata -------------------------------------------

/// Metadata that does not parse within the bounds.
struct Bad;
type R<T> = Result<T, Bad>;

fn slice(buf: &[u8], at: usize, len: usize) -> R<&[u8]> {
    buf.get(at..at.checked_add(len).ok_or(Bad)?).ok_or(Bad)
}

fn u16_at(buf: &[u8], at: usize) -> R<u16> {
    Ok(u16::from_le_bytes(
        slice(buf, at, 2)?.try_into().map_err(|_| Bad)?,
    ))
}

fn u32_at(buf: &[u8], at: usize) -> R<u32> {
    Ok(u32::from_le_bytes(
        slice(buf, at, 4)?.try_into().map_err(|_| Bad)?,
    ))
}

/// One flatbuffer table: its position and its vtable.
#[derive(Clone, Copy)]
struct Table<'a> {
    buf: &'a [u8],
    pos: usize,
    vtable: usize,
    vtable_len: usize,
}

impl<'a> Table<'a> {
    fn at(buf: &'a [u8], pos: usize) -> R<Self> {
        let soffset = i64::from(u32_at(buf, pos)? as i32);
        let vtable =
            usize::try_from(i64::try_from(pos).map_err(|_| Bad)? - soffset).map_err(|_| Bad)?;
        let vtable_len = usize::from(u16_at(buf, vtable)?);
        if vtable_len < 4 || vtable_len % 2 != 0 {
            return Err(Bad);
        }
        slice(buf, vtable, vtable_len)?;
        Ok(Self {
            buf,
            pos,
            vtable,
            vtable_len,
        })
    }

    fn root(buf: &'a [u8]) -> R<Self> {
        Self::at(buf, usize::try_from(u32_at(buf, 0)?).map_err(|_| Bad)?)
    }

    /// Where field `index` is, or `None` when it is absent.
    fn field(&self, index: usize) -> R<Option<usize>> {
        let entry = 4 + 2 * index;
        if entry + 2 > self.vtable_len {
            return Ok(None);
        }
        match u16_at(self.buf, self.vtable + entry)? {
            0 => Ok(None),
            offset => Ok(Some(self.pos.checked_add(usize::from(offset)).ok_or(Bad)?)),
        }
    }

    fn scalar<const N: usize>(&self, index: usize) -> R<Option<[u8; N]>> {
        match self.field(index)? {
            None => Ok(None),
            Some(at) => Ok(Some(slice(self.buf, at, N)?.try_into().map_err(|_| Bad)?)),
        }
    }

    fn u8(&self, index: usize, default: u8) -> R<u8> {
        Ok(self.scalar::<1>(index)?.map_or(default, |b| b[0]))
    }

    fn bool(&self, index: usize) -> R<bool> {
        Ok(self.u8(index, 0)? != 0)
    }

    fn i16(&self, index: usize, default: i16) -> R<i16> {
        Ok(self.scalar(index)?.map_or(default, i16::from_le_bytes))
    }

    fn i32(&self, index: usize, default: i32) -> R<i32> {
        Ok(self.scalar(index)?.map_or(default, i32::from_le_bytes))
    }

    fn i64(&self, index: usize, default: i64) -> R<i64> {
        Ok(self.scalar(index)?.map_or(default, i64::from_le_bytes))
    }

    /// The object an offset field points at.
    fn target(&self, index: usize) -> R<Option<usize>> {
        match self.field(index)? {
            None => Ok(None),
            Some(at) => {
                let offset = usize::try_from(u32_at(self.buf, at)?).map_err(|_| Bad)?;
                Ok(Some(at.checked_add(offset).ok_or(Bad)?))
            }
        }
    }

    fn table(&self, index: usize) -> R<Option<Table<'a>>> {
        self.target(index)?
            .map(|at| Table::at(self.buf, at))
            .transpose()
    }

    fn string(&self, index: usize) -> R<Option<&'a str>> {
        let Some(at) = self.target(index)? else {
            return Ok(None);
        };
        let len = usize::try_from(u32_at(self.buf, at)?).map_err(|_| Bad)?;
        if len > MAX_NAME_BYTES {
            return Err(Bad);
        }
        let bytes = slice(self.buf, at + 4, len)?;
        std::str::from_utf8(bytes).map(Some).map_err(|_| Bad)
    }

    /// The tables of a vector-of-tables field.
    fn tables(&self, index: usize, budget: usize) -> R<Vec<Table<'a>>> {
        let Some(at) = self.target(index)? else {
            return Ok(Vec::new());
        };
        let len = usize::try_from(u32_at(self.buf, at)?).map_err(|_| Bad)?;
        if len > budget {
            return Err(Bad);
        }
        (0..len)
            .map(|i| {
                let element = at + 4 + 4 * i;
                let offset = usize::try_from(u32_at(self.buf, element)?).map_err(|_| Bad)?;
                Table::at(self.buf, element.checked_add(offset).ok_or(Bad)?)
            })
            .collect()
    }
}

const SCHEMA: u8 = 1;
const DICTIONARY_BATCH: u8 = 2;
const RECORD_BATCH: u8 = 3;

/// The schema and row count of an Arrow IPC stream.
fn arrow(stream: &[u8]) -> R<Observed> {
    let mut at = 0;
    let mut fields = None;
    let mut rows: i64 = 0;
    while at < stream.len() {
        let mut len = u32_at(stream, at)?;
        at += 4;
        if len == u32::MAX {
            // The continuation marker precedes the length.
            len = u32_at(stream, at)?;
            at += 4;
        }
        if len == 0 {
            break;
        }
        let len = usize::try_from(len).map_err(|_| Bad)?;
        let metadata = slice(stream, at, len)?;
        at += len;
        let message = Table::root(metadata)?;
        let body = usize::try_from(message.i64(3, 0)?).map_err(|_| Bad)?;
        slice(stream, at, body)?;
        at += body;
        let header = message.table(2)?.ok_or(Bad)?;
        match (message.u8(1, 0)?, &fields) {
            (SCHEMA, None) => {
                let mut count = 0;
                fields = Some(schema_fields(&header, 0, &mut count)?);
            }
            (DICTIONARY_BATCH, Some(_)) => {}
            (RECORD_BATCH, Some(_)) => {
                let length = header.i64(0, 0)?;
                if length < 0 {
                    return Err(Bad);
                }
                rows = rows.checked_add(length).ok_or(Bad)?;
            }
            _ => return Err(Bad),
        }
    }
    Ok(Observed::Arrow {
        fields: fields.ok_or(Bad)?,
        rows,
    })
}

/// The fields of a `Schema` table (field 1) or a `Field` table's children
/// (field 5).
fn schema_fields(table: &Table<'_>, depth: usize, count: &mut usize) -> R<Vec<Field>> {
    children(table, 1, depth, count)
}

fn children(table: &Table<'_>, index: usize, depth: usize, count: &mut usize) -> R<Vec<Field>> {
    if depth >= MAX_DEPTH {
        return Err(Bad);
    }
    table
        .tables(index, MAX_FIELDS - *count)?
        .iter()
        .map(|child| field(child, depth, count))
        .collect()
}

fn field(table: &Table<'_>, depth: usize, count: &mut usize) -> R<Field> {
    *count += 1;
    if *count > MAX_FIELDS {
        return Err(Bad);
    }
    let name = table.string(0)?.unwrap_or_default().to_owned();
    let nullable = table.bool(1)?;
    let fields = children(table, 5, depth + 1, count)?;
    let mut data_type = type_name(table.u8(2, 0)?, table.table(3)?, &fields)?;
    if let Some(dictionary) = table.table(4)? {
        let indices = match dictionary.table(1)? {
            Some(int) => int_name(&int)?,
            None => "int32".to_owned(),
        };
        data_type = format!(
            "dictionary<values={data_type}, indices={indices}, ordered={}>",
            u8::from(dictionary.bool(2)?)
        );
    }
    if data_type.len() > MAX_BODY_BYTES {
        return Err(Bad);
    }
    Ok(Field {
        name,
        data_type,
        nullable,
        fields,
    })
}

fn unit(value: i16) -> R<&'static str> {
    Ok(match value {
        0 => "s",
        1 => "ms",
        2 => "us",
        3 => "ns",
        _ => return Err(Bad),
    })
}

fn int_name(int: &Table<'_>) -> R<String> {
    let width = int.i32(0, 0)?;
    if ![8, 16, 32, 64].contains(&width) {
        return Err(Bad);
    }
    Ok(format!("{}int{width}", if int.bool(1)? { "" } else { "u" }))
}

/// `name: type`, as nested type names show a child.
fn child_text(field: &Field) -> String {
    let not_null = if field.nullable { "" } else { " not null" };
    format!("{}: {}{not_null}", field.name, field.data_type)
}

fn joined(fields: &[Field]) -> R<String> {
    let total: usize = fields
        .iter()
        .map(|f| f.name.len() + f.data_type.len() + 12)
        .sum();
    if total > MAX_BODY_BYTES {
        return Err(Bad);
    }
    Ok(fields.iter().map(child_text).collect::<Vec<_>>().join(", "))
}

fn one(fields: &[Field]) -> R<String> {
    match fields {
        [child] => joined(std::slice::from_ref(child)),
        _ => Err(Bad),
    }
}

/// The Arrow type name of a `Type` union member.
fn type_name(kind: u8, table: Option<Table<'_>>, fields: &[Field]) -> R<String> {
    let int = |index, default| table.map_or(Ok(default), |t| t.i32(index, default));
    let short = |index, default| table.map_or(Ok(default), |t| t.i16(index, default));
    Ok(match kind {
        1 => "null".to_owned(),
        2 => int_name(&table.ok_or(Bad)?)?,
        3 => match short(0, 0)? {
            0 => "halffloat",
            1 => "float",
            2 => "double",
            _ => return Err(Bad),
        }
        .to_owned(),
        4 => "binary".to_owned(),
        5 => "string".to_owned(),
        6 => "bool".to_owned(),
        7 => format!("decimal{}({}, {})", int(2, 128)?, int(0, 0)?, int(1, 0)?),
        8 => match short(0, 1)? {
            0 => "date32[day]",
            1 => "date64[ms]",
            _ => return Err(Bad),
        }
        .to_owned(),
        9 => format!("time{}[{}]", int(1, 32)?, unit(short(0, 1)?)?),
        10 => {
            let unit = unit(short(0, 0)?)?;
            match table.map(|t| t.string(1)).transpose()?.flatten() {
                Some(zone) => format!("timestamp[{unit}, tz={zone}]"),
                None => format!("timestamp[{unit}]"),
            }
        }
        11 => match short(0, 0)? {
            0 => "month_interval",
            1 => "day_time_interval",
            2 => "month_day_nano_interval",
            _ => return Err(Bad),
        }
        .to_owned(),
        12 => format!("list<{}>", one(fields)?),
        13 => format!("struct<{}>", joined(fields)?),
        14 => {
            let mode = if short(0, 0)? == 1 { "dense" } else { "sparse" };
            format!("{mode}_union<{}>", joined(fields)?)
        }
        15 => format!("fixed_size_binary[{}]", int(0, 0)?),
        16 => format!("fixed_size_list<{}>[{}]", one(fields)?, int(0, 0)?),
        17 => match fields {
            [entries] if entries.fields.len() == 2 => format!(
                "map<{}, {}>",
                entries.fields[0].data_type, entries.fields[1].data_type
            ),
            _ => return Err(Bad),
        },
        18 => format!("duration[{}]", unit(short(0, 1)?)?),
        19 => "large_binary".to_owned(),
        20 => "large_string".to_owned(),
        21 => format!("large_list<{}>", one(fields)?),
        22 => format!("run_end_encoded<{}>", joined(fields)?),
        23 => "binary_view".to_owned(),
        24 => "string_view".to_owned(),
        25 => format!("list_view<{}>", one(fields)?),
        26 => format!("large_list_view<{}>", one(fields)?),
        _ => return Err(Bad),
    })
}

// --- npy header -----------------------------------------------------------

/// The dtype and shape of an npy file's header. A structured dtype (a
/// `descr` list) is not observed.
fn npy(file: &[u8]) -> Option<Observed> {
    let rest = file.strip_prefix(b"\x93NUMPY")?;
    let (&major, rest) = rest.split_first()?;
    let (_minor, rest) = rest.split_first()?;
    let (len, rest) = match major {
        1 => (
            usize::from(u16::from_le_bytes(rest.get(..2)?.try_into().ok()?)),
            rest.get(2..)?,
        ),
        2 | 3 => (
            usize::try_from(u32::from_le_bytes(rest.get(..4)?.try_into().ok()?)).ok()?,
            rest.get(4..)?,
        ),
        _ => return None,
    };
    if len > MAX_BODY_BYTES {
        return None;
    }
    let header = std::str::from_utf8(rest.get(..len)?).ok()?;
    let mut dtype = None;
    let mut shape = None;
    let mut text = header.trim().strip_prefix('{')?.trim_start();
    while !text.starts_with('}') {
        let (key, after) = quoted(text)?;
        let after = after.trim_start().strip_prefix(':')?.trim_start();
        text = match key {
            "descr" => {
                let (value, after) = quoted(after)?;
                dtype = Some(value.to_owned());
                after
            }
            "shape" => {
                let inner = after.strip_prefix('(')?;
                let end = inner.find(')')?;
                let dims = inner[..end]
                    .split(',')
                    .map(str::trim)
                    .filter(|dim| !dim.is_empty())
                    .map(|dim| dim.parse::<u64>().ok())
                    .collect::<Option<Vec<_>>>()?;
                shape = Some(dims);
                &inner[end + 1..]
            }
            "fortran_order" => {
                let end = after.find(|c: char| c == ',' || c == '}')?;
                if !matches!(after[..end].trim(), "True" | "False") {
                    return None;
                }
                &after[end..]
            }
            _ => return None,
        }
        .trim_start();
        text = text.strip_prefix(',').unwrap_or(text).trim_start();
    }
    Some(Observed::Npy {
        dtype: dtype?,
        shape: shape?,
    })
}

/// A single-quoted Python string without escapes, and the text after it.
fn quoted(text: &str) -> Option<(&str, &str)> {
    let inner = text.strip_prefix('\'')?;
    let end = inner.find('\'')?;
    let value = &inner[..end];
    (!value.contains('\\')).then_some((value, &inner[end + 1..]))
}

#[cfg(test)]
mod tests {
    use super::*;

    // Written by polars 2.2.0 and numpy 2.5.2; the cell values are
    // distinctive so that the tests can show none is read.
    const ORDERS_V1: &[u8] = include_bytes!("observed/fixtures/orders_v1.arrows");
    const ORDERS_V2: &[u8] = include_bytes!("observed/fixtures/orders_v2.arrows");
    const FRAME: &[u8] = include_bytes!("observed/fixtures/frame.arrows");
    const MATRIX: &[u8] = include_bytes!("observed/fixtures/matrix.npy");

    fn tagged(tag: &[u8], kind: &[u8], payload: &[u8]) -> Vec<u8> {
        [tag, kind, payload].concat()
    }

    fn arrow_value(stream: &[u8]) -> Vec<u8> {
        tagged(ARROW_TAG, b"p", stream)
    }

    fn names(observed: &Observed) -> Vec<(String, String, bool)> {
        let Observed::Arrow { fields, .. } = observed else {
            panic!("not arrow: {observed:?}")
        };
        fields
            .iter()
            .map(|f| (f.name.clone(), f.data_type.clone(), f.nullable))
            .collect()
    }

    #[test]
    fn arrow_names_types_nullability_and_rows() {
        let v1 = observe(&arrow_value(ORDERS_V1)).expect("observed");
        assert_eq!(v1.rows(), Some(3));
        let fields = names(&v1);
        assert_eq!(
            fields.iter().map(|f| f.0.as_str()).collect::<Vec<_>>(),
            ["order_id", "region", "amount"]
        );
        assert_eq!(fields[0].1, "int64");
        assert_eq!(fields[2].1, "int64");
        assert!(fields.iter().all(|f| f.2), "{fields:?}");
        assert!(fields[1].1.contains("string"), "{fields:?}");
        let v2 = observe(&arrow_value(ORDERS_V2)).expect("observed");
        assert_eq!(names(&v2)[2].1, "double");
        assert_ne!(v1.digest(), v2.digest());
        let frame = observe(&arrow_value(FRAME)).expect("observed");
        assert_eq!(frame.rows(), Some(2));
        assert_eq!(names(&frame)[1].1, "bool");
        assert_eq!(names(&frame)[2].1, "timestamp[us, tz=UTC]");
    }

    #[test]
    fn no_cell_value_is_in_an_observation() {
        for stream in [ORDERS_V1, ORDERS_V2, FRAME] {
            let value = arrow_value(stream);
            assert!(value.windows(5).any(|w| w == b"cell-"));
            let observed = observe(&value).expect("observed");
            let [schema, link] = observed.records(
                &AcceptanceRow {
                    commit: "c".into(),
                    invocation: flow_model::native_task::InvocationId {
                        run: "r".into(),
                        revision: "v".into(),
                        task: "t".into(),
                    },
                    epoch: 1,
                    attempt: "a".into(),
                    status: flow_model::native_task::OutcomeStatus::Succeeded,
                    outcome: "o".into(),
                    accepted_at_ms: 0,
                },
                "out",
            );
            let text = format!("{schema:?}{link:?}");
            assert!(!text.contains("cell-"), "{text}");
            for number in ["4219", "8823", "101"] {
                assert!(!text.contains(number), "{text}");
            }
        }
    }

    #[test]
    fn digest_is_of_names_and_types_not_counts() {
        let observed = observe(&arrow_value(ORDERS_V1)).unwrap();
        let Observed::Arrow { fields, .. } = observed.clone() else {
            unreachable!()
        };
        let more = Observed::Arrow { fields, rows: 9 };
        assert_eq!(observed.digest(), more.digest());
        assert!(
            observed
                .body()
                .starts_with("{\"fields\":[{\"name\":\"order_id\"")
        );
    }

    #[test]
    fn npy_dtype_and_shape() {
        let observed = observe(&tagged(NPY_TAG, b"", MATRIX)).expect("observed");
        assert_eq!(
            observed,
            Observed::Npy {
                dtype: "<i8".into(),
                shape: vec![2, 3]
            }
        );
        assert_eq!(observed.shape().as_deref(), Some("[2,3]"));
        assert_eq!(observed.body(), r#"{"dtype":"<i8","format":"npy/1"}"#);
        let header = |text: &str| {
            let mut file = b"\x93NUMPY\x01\x00".to_vec();
            file.extend((text.len() as u16).to_le_bytes());
            file.extend(text.as_bytes());
            tagged(NPY_TAG, b"", &file)
        };
        let scalar = observe(&header(
            "{'descr': '|b1', 'fortran_order': False, 'shape': (), }",
        ));
        assert_eq!(scalar.and_then(|o| o.shape()).as_deref(), Some("[]"));
        let structured = "{'descr': [('a', '<i8')], 'fortran_order': False, 'shape': (1,), }";
        assert_eq!(observe(&header(structured)), None);
    }

    #[test]
    fn other_values_and_malformed_metadata_record_nothing() {
        assert_eq!(observe(b"{\"rows\": [1, 2]}"), None);
        assert_eq!(observe(b"\x80\x04pickle"), None);
        let value = arrow_value(ORDERS_V1);
        for cut in [ARROW_TAG.len() + 1, ARROW_TAG.len() + 9, value.len() / 2] {
            assert_eq!(observe(&value[..cut]), None, "cut at {cut}");
        }
        // Any byte flipped either still parses or records nothing.
        for at in ARROW_TAG.len() + 1..value.len() {
            let mut flipped = value.clone();
            flipped[at] ^= 0xa5;
            if let Some(observed) = observe(&flipped) {
                assert!(observed.is_well_formed());
            }
        }
    }
}
