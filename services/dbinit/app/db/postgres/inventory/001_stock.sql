create table stock (
  product_id text primary key,
  quantity   integer not null default 0 check (quantity >= 0),
  reserved   integer not null default 0 check (reserved >= 0),
  updated_at timestamptz not null default now()
);

create table stock_movements (
  id         bigserial primary key,
  product_id text not null references stock (product_id),
  change     integer not null,
  reason     text not null,
  order_id   bigint,
  created_at timestamptz not null default now()
);
create index stock_movements_product_idx on stock_movements (product_id);
