-- Exact invocation, latest attempt (reverse attempt PK lookup), and unique
-- acceptance and reservation. Check release parity using the native write
-- reservation predicate, without loading resolution records or payloads.
SELECT i.state AS invocation_state, i.epoch, i.retry_safe, i.retry_delay_ms, i.scope_count,
       t.id AS attempt, t.state AS attempt_state, t.epoch AS attempt_epoch, a.commit_id,
       r.generation, r.epoch AS reservation_epoch, r.released,
       -- An original that adopted its once replacement's result resolved by that use.
       ((coalesce(a.succeeded, 0) = 1 AND ou.hold_generation IS NULL) + (h.hold_generation IS NOT NULL) +
        (u.attempt IS NOT NULL) + (du.attempt IS NOT NULL) +
        (ou.hold_generation IS NOT NULL)) AS resolutions
FROM invocation i
LEFT JOIN attempt t ON (t.run, t.revision, t.task) = (i.run, i.revision, i.task)
    AND t.epoch = (SELECT latest.epoch FROM attempt latest
        WHERE (latest.run, latest.revision, latest.task) = (i.run, i.revision, i.task)
        ORDER BY latest.epoch DESC LIMIT 1)
LEFT JOIN accepted a ON (a.run, a.revision, a.task) = (i.run, i.revision, i.task)
LEFT JOIN write_reservation r ON (r.run, r.revision, r.task) = (i.run, i.revision, i.task)
LEFT JOIN hold_release h ON h.hold_generation = r.generation
LEFT JOIN dispatch_gate_seal s ON s.hold_generation = r.generation
LEFT JOIN non_start_use u ON u.attempt = s.attempt
LEFT JOIN deliberate_repeat d ON d.hold_generation = r.generation
LEFT JOIN deliberate_repeat_use du ON du.attempt = d.attempt
LEFT JOIN once_recovery_use ou ON ou.hold_generation = r.generation
WHERE (i.run, i.revision, i.task) = (?1, ?2, ?3)
