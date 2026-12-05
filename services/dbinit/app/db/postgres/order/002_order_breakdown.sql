-- the split of the order total (subtotal, coupon discount, shipping, tax); total_cents stays what the customer pays
alter table orders
  add column subtotal_cents bigint not null default 0,
  add column discount_cents bigint not null default 0,
  add column shipping_cents bigint not null default 0,
  add column tax_cents      bigint not null default 0,
  add column coupon_code    text;
-- orders from before: no split known, the subtotal is the total
update orders set subtotal_cents = total_cents where subtotal_cents = 0;
