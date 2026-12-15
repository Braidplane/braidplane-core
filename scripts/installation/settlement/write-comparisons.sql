INSERT INTO settlement_comparisons
SELECT evaluation_id, batch_id, line_id, provider_event_id, event_type, order_id, currency,
       reported_gross, reported_fee, reported_net, ledger_order_id, ledger_gross,
       difference, unmatched, run_id
FROM input
