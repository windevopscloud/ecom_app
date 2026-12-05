-- who a delivery belongs to (a delivery has the id of its order), so customers can see only their own
CREATE TABLE IF NOT EXISTS ecom_delivery.deliveries (
  delivery_id bigint PRIMARY KEY,
  customer_id text,
  created_at  timestamp
);
