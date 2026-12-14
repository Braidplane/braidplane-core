SELECT l.evaluation_id, l.batch_id, l.line_id, l.provider_event_id, l.event_type,
       l.order_id, l.currency, l.reported_gross, l.reported_fee, l.reported_net,
       b.order_id AS ledger_order_id, b.ledger_gross,
       l.reported_gross - b.ledger_gross AS difference,
       CASE WHEN b.ledger_gross IS NULL THEN 1 ELSE 0 END AS unmatched, r.run_id
FROM settlement_demo_lines l
LEFT JOIN settlement_demo_ledger b USING (provider_event_id, event_type, currency)
CROSS JOIN demo_run r
ORDER BY l.line_id
