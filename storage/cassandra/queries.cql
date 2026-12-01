-- Twenty most recent transactions for one card.
-- Clustering is already event_timestamp DESC, so LIMIT returns the newest rows.
SELECT card_id, event_timestamp, transaction_id, merchant_id, amount, currency, city, latitude, longitude
FROM paytanja.transactions_by_card
WHERE card_id = ?
LIMIT 20;
