-- the reason staff gave when they cancelled the order (shown to the customer)
alter table orders add column cancel_reason text;
