INSERT INTO products (sku, name, price)
SELECT sku, label, 0 FROM input
ON DUPLICATE KEY UPDATE name = VALUES(name)
