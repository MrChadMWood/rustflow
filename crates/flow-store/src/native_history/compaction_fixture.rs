//! Test-only two-file packing, with no batch ACK or generation authority.

use super::*;
use flow_model::{native_history::OutcomeEvent, native_task::InvocationId};
use parquet::column::writer::ColumnCloseResult;

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Rewrite {
    pub(crate) data: ObjectPin,
    // Ordered by row-group index, not by a watermark or a row's event time.
    pub(crate) originals: [BatchArchiveReferences; 2],
}

fn valid_inputs([first, second]: &[OutcomeBatch; 2]) -> bool {
    first.is_valid()
        && second.is_valid()
        && first.manifest.is_some()
        && second.manifest.is_some()
        && first.source.namespace == second.source.namespace
        && first.batch_id < second.batch_id
        && !first.events.iter().any(|event| {
            second
                .events
                .binary_search_by(|other| other.event_id.cmp(&event.event_id))
                .is_ok()
        })
}

impl HistoryArchive {
    pub(crate) fn pack_two<E: From<io::Error>>(
        &self,
        batches: &[OutcomeBatch; 2],
        mut finalize: impl FnMut(&dyn Fn() -> io::Result<()>) -> Result<(), E>,
    ) -> Result<Rewrite, E> {
        if !valid_inputs(batches) {
            return Err(invalid().into());
        }
        let mut bytes = Vec::new();
        let (first, second) = (|| -> io::Result<_> {
            let schema = parse_message_type(SCHEMA).map_err(|_| invalid())?;
            let mut writer = SerializedFileWriter::new(
                &mut bytes,
                Arc::new(schema),
                Arc::new(WriterProperties::builder().build()),
            )
            .map_err(|_| invalid())?;
            let first = self.pack_group(&mut writer, &batches[0])?;
            let second = self.pack_group(&mut writer, &batches[1])?;
            writer.close().map_err(|_| invalid())?;
            Ok((first, second))
        })()?;
        if !(1..=MAX_PARQUET_BYTES).contains(&(bytes.len() as u64)) {
            return Err(invalid().into());
        }
        let path = BatchManifest::parquet_path(&blob_digest(&bytes)).ok_or_else(invalid)?;
        let rewrite = Rewrite {
            data: pin(&path, &bytes),
            originals: [first, second],
        };
        self.install_checked(&path, &bytes, &mut finalize)?;
        self.verify_file(&rewrite.data)?;
        self.0.sync_all()?;
        Ok(rewrite)
    }

    fn pack_group(
        &self,
        writer: &mut SerializedFileWriter<&mut Vec<u8>>,
        batch: &OutcomeBatch,
    ) -> io::Result<BatchArchiveReferences> {
        let original = self.read_batch_references(batch)?.ok_or_else(invalid)?;
        let file = self.verify_file(&original.parquet)?;
        // Use the exporter’s full v1 schema and row check before copying any
        // column chunks. A matching file hash alone is insufficient.
        verify_rows(file.try_clone()?, batch).map_err(|_| invalid())?;
        let input = SerializedFileReader::new(file.try_clone()?).map_err(|_| invalid())?;
        let metadata = input.metadata().row_group(0);
        let mut group = writer.next_row_group().map_err(|_| invalid())?;
        for column in metadata.columns() {
            group
                .append_column(
                    &file,
                    ColumnCloseResult {
                        bytes_written: column.compressed_size() as u64,
                        rows_written: metadata.num_rows() as u64,
                        metadata: column.clone(),
                        bloom_filter: None,
                        column_index: None,
                        offset_index: None,
                    },
                )
                .map_err(|_| invalid())?;
        }
        group.close().map_err(|_| invalid())?;
        Ok(original)
    }

    /// Reopen only the packed object. The caller independently supplies the
    /// original trusted batch evidence; this descriptor is not a manifest.
    pub(crate) fn read_packed(
        &self,
        rewrite: &Rewrite,
        batches: &[OutcomeBatch; 2],
    ) -> io::Result<[Vec<OutcomeEvent>; 2]> {
        if !valid_inputs(batches)
            || !(1..=MAX_PARQUET_BYTES).contains(&rewrite.data.size)
            || BatchManifest::parquet_path(&rewrite.data.sha256).as_ref()
                != Some(&rewrite.data.path)
        {
            return Err(invalid());
        }
        let (file, bytes) = self
            .read_file(&rewrite.data.path, rewrite.data.size)?
            .ok_or_else(invalid)?;
        if pin(&rewrite.data.path, &bytes) != rewrite.data {
            return Err(invalid());
        }
        let reader = SerializedFileReader::new(file).map_err(|_| invalid())?;
        if reader.num_row_groups() != 2
            || reader.metadata().file_metadata().schema()
                != &parse_message_type(SCHEMA).map_err(|_| invalid())?
        {
            return Err(invalid());
        }

        let mut result = [Vec::new(), Vec::new()];
        for (index, (batch, events)) in batches.iter().zip(&mut result).enumerate() {
            if batch.manifest.as_ref() != Some(&rewrite.originals[index].manifest) {
                return Err(invalid());
            }
            let group = reader.get_row_group(index).map_err(|_| invalid())?;
            if group.metadata().num_rows() != batch.events.len() as i64 {
                return Err(invalid());
            }
            let mut rows = group.get_row_iter(None).map_err(|_| invalid())?;
            for expected in &batch.events {
                let row = rows.next().ok_or_else(invalid)?.map_err(|_| invalid())?;
                let event = (|| -> parquet::errors::Result<_> {
                    Ok(OutcomeEvent {
                        event_id: row.get_string(0)?.clone(),
                        invocation: InvocationId {
                            run: row.get_string(1)?.clone(),
                            revision: row.get_string(2)?.clone(),
                            task: row.get_string(3)?.clone(),
                        },
                        epoch: row.get_long(4)?,
                        succeeded: row.get_bool(5)?,
                        outcome_digest: row.get_string(6)?.clone(),
                    })
                })()
                .map_err(|_| invalid())?;
                if &event != expected {
                    return Err(invalid());
                }
                events.push(event);
            }
            if rows.next().is_some() {
                return Err(invalid());
            }
        }
        Ok(result)
    }
}
