# Static catalog screenshots

These Chromium screenshots show the static catalog browsing a native export
over static HTTP with RustFlow stopped. The example follows
a scheduled JSON capture and two consumers of the same source.

## Find a run

Choose **Runs** and select **Find** to browse the current snapshot. Open a
result to inspect the retained evidence for that run.

![Static catalog with the Runs collection selected and one discovery result](catalog-run-discovery.png)

## Inspect a run

The highlighted result stays in view while you inspect the run. Choose an
evidence section above the run name and select **Go** to jump straight to it.
**Results** returns focus to discovery without fetching another page.

![Selected run beside its attempts and exact consumption evidence](catalog-run-detail.png)

## Inspect an empty capture

A scheduled poll can complete successfully without producing a landing. The
catalog shows the retained trigger, evaluation, and request for that occurrence.

![Completed-empty schedule occurrence with its trigger, evaluation, request, and retained pins](catalog-scheduled-empty.png)

## Compare consumer progress

The ordered consumer still has an earlier batch pending after the empty poll.

![Earlier capture batch listed in the ordered consumer's backlog](catalog-ordered-backlog.png)

An independent consumer has a native confirmation for the same input.
The catalog labels this separately from destination finality.

![Exact consumption evidence showing a native confirmation and its original input](catalog-native-confirmation.png)
