-- who the customer is, for the staff console: a customer number, the e-mail, the name and only the last 4 digits of the mobile
alter table orders add column customer_no int, add column customer_email text, add column customer_name text, add column customer_phone_last4 text;
-- orders before this: number the customers in the order of their first order (the e-mail, name and mobile fill in when the customer signs in again)
update orders o set customer_no = n.rn from (select customer_id, (row_number() over (order by min(id)))::int as rn from orders group by customer_id) n where o.customer_id = n.customer_id;
create index orders_customer_no_idx on orders (customer_no);
