-- when the order was delivered (starts the refund window) and the refund requests of the order (JSON text)
alter table orders add column delivered_at timestamptz, add column refunds text;
-- orders delivered before this column existed: use the last update as the delivery time
update orders set delivered_at = updated_at where status = 'delivered' and delivered_at is null;
