-- name and category of the product, copied from the catalog through the ecom.catalog.events topic
alter table stock add column name text;
alter table stock add column category text;
