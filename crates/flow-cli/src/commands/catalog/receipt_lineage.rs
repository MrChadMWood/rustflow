//! Project only original per-parameter bindings. The reverse adjacency is
//! the transpose of those exact edges, not an invocation-wide cross-product.
use super::*;
use std::collections::BTreeMap;

pub(super) fn export(
    db: &Path,
    destination: &Path,
    run: &str,
    incarnation: &str,
    revision: &str,
) -> Result<Value, Error> {
    let store = SqliteTaskStore::open_read_only(db).map_err(|_| Error("CATALOG_SOURCE_FAILED"))?;
    let (read, graph) = store
        .read_catalog_receipt_lineage(run, incarnation, revision)
        .map_err(|_| Error("CATALOG_SELECTION_UNAVAILABLE"))?;
    drop(store);
    export_selected_with_invocations(
        NativeBackend::Sqlite,
        destination,
        run,
        read,
        None,
        None,
        Details {
            receipt_lineage: Some(graph),
            ..Details::default()
        },
    )
}

// Directory references are generation-relative. Hash the logical graph
// separately so republication alone does not change the selected native cut.
pub(super) fn seal_graph(
    pages: &mut Pages,
    generation: &str,
    read: &CatalogAcceptedRun,
    graph: CatalogReceiptLineage,
) -> Result<(Value, Value), Error> {
    const FORMAT: &str = "rustflow.catalog-receipt-lineage/1";
    let mut downstream = BTreeMap::<_, Vec<_>>::new();
    for (consumer, inputs) in &graph.inputs {
        for (input, producer) in inputs {
            downstream
                .entry(producer.as_str())
                .or_default()
                .push(json!({"task":consumer,"input":input}));
        }
    }
    let mut entries = Vec::new();
    let mut selected = Vec::new();
    for row in &read.tasks {
        let completion = &row.receipt.completion;
        let id = &completion.fence.invocation;
        let task = &id.task;
        let label = task.replace('_', " ").to_ascii_lowercase();
        let pin = json!({"task":task,"attempt":completion.fence.attempt,
            "commit":completion.commit,"outcome":completion.outcome});
        let upstream = graph.inputs[task]
            .iter()
            .map(|(input, producer)| json!({"task":producer,"input":input}))
            .collect::<Vec<_>>();
        let data = json!({"invocation":id,"pin":pin,"upstream":upstream,
            "downstream":downstream.remove(task.as_str()).unwrap_or_default()});
        selected.push(data.clone());
        let detail = seal(pages, generation, PageKind::ReceiptLineage, data)?;
        entries.push(json!({"pin":pin,"label":label,"detail":detail}));
    }
    Ok((
        json!({"format":FORMAT,"revision":graph.revision,"entries":entries}),
        json!([FORMAT, graph.revision, selected]),
    ))
}
