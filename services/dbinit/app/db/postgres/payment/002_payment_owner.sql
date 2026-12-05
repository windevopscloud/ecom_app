-- the customer who owns the payment, and one payment per order
alter table payments add column customer_id text;
create unique index payments_order_uidx on payments (order_id);
