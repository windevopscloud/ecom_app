create table orders (
  id          bigserial primary key,
  customer_id text not null,
  status      text not null default 'created',
  total_cents bigint not null default 0,
  currency    text not null default 'usd',
  created_at  timestamptz not null default now(),
  updated_at  timestamptz not null default now()
);
create index orders_customer_idx on orders (customer_id);

create table order_items (
  id          bigserial primary key,
  order_id    bigint not null references orders (id) on delete cascade,
  product_id  text not null,
  quantity    integer not null check (quantity > 0),
  price_cents bigint not null
);
create index order_items_order_idx on order_items (order_id);
