INSERT INTO settlement_totals
SELECT evaluation_id, batch_id, currency, count(*), count(ledger_gross),
       count(*) - count(ledger_gross), sum(reported_gross), sum(reported_fee),
       sum(reported_net), sum(ledger_gross), sum(difference), run_id
FROM input
GROUP BY evaluation_id, batch_id, currency, run_id
