create table payments (
  id                 bigserial primary key,
  order_id           bigint not null,
  stripe_payment_id  text unique,
  status             text not null default 'pending',
  amount_cents       bigint not null,
  currency           text not null default 'usd',
  created_at         timestamptz not null default now(),
  updated_at         timestamptz not null default now()
);
create index payments_order_idx on payments (order_id);

create table refunds (
  id               bigserial primary key,
  payment_id       bigint not null references payments (id),
  stripe_refund_id text unique,
  amount_cents     bigint not null,
  reason           text,
  created_at       timestamptz not null default now()
);

-- Stripe webhook events already handled (makes the webhook idempotent)
create table stripe_events (
  event_id    text primary key,
  type        text not null,
  received_at timestamptz not null default now()
);
