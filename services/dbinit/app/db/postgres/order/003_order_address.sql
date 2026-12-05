-- the delivery address chosen at checkout, kept as a copy (JSON text) so later edits of the address book do not change old orders
alter table orders add column ship_address text;
