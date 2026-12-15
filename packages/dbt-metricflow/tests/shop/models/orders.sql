SELECT *
FROM (VALUES (10, 1, 5.00), (11, 2, 20.00), (12, 3, 30.00), (13, 3, 1.50)) AS t (order_id, customer_id, amount)
