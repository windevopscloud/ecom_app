-- Run by the dbinit job as the Cassandra admin. {dc} is replaced with the datacenter name.
-- Replication factor 1 because dev runs a single node.

CREATE KEYSPACE IF NOT EXISTS ecom_order
  WITH replication = {'class': 'NetworkTopologyStrategy', '{dc}': 1};
CREATE TABLE IF NOT EXISTS ecom_order.order_events (
  order_id    bigint,
  event_time  timeuuid,
  event_type  text,
  payload     text,
  PRIMARY KEY ((order_id), event_time)
) WITH CLUSTERING ORDER BY (event_time DESC);
GRANT SELECT ON KEYSPACE ecom_order TO "order";
GRANT MODIFY ON KEYSPACE ecom_order TO "order";

CREATE KEYSPACE IF NOT EXISTS ecom_delivery
  WITH replication = {'class': 'NetworkTopologyStrategy', '{dc}': 1};
CREATE TABLE IF NOT EXISTS ecom_delivery.delivery_events (
  delivery_id bigint,
  event_time  timeuuid,
  status      text,
  location    text,
  PRIMARY KEY ((delivery_id), event_time)
) WITH CLUSTERING ORDER BY (event_time DESC);
GRANT SELECT ON KEYSPACE ecom_delivery TO "delivery";
GRANT MODIFY ON KEYSPACE ecom_delivery TO "delivery";

CREATE KEYSPACE IF NOT EXISTS ecom_driver
  WITH replication = {'class': 'NetworkTopologyStrategy', '{dc}': 1};
CREATE TABLE IF NOT EXISTS ecom_driver.driver_locations (
  driver_id   text,
  recorded_at timestamp,
  lat         double,
  lon         double,
  PRIMARY KEY ((driver_id), recorded_at)
) WITH CLUSTERING ORDER BY (recorded_at DESC);
GRANT SELECT ON KEYSPACE ecom_driver TO "driver";
GRANT MODIFY ON KEYSPACE ecom_driver TO "driver";

CREATE KEYSPACE IF NOT EXISTS ecom_notification
  WITH replication = {'class': 'NetworkTopologyStrategy', '{dc}': 1};
CREATE TABLE IF NOT EXISTS ecom_notification.notification_log (
  customer_id text,
  sent_at     timeuuid,
  channel     text,
  subject     text,
  status      text,
  PRIMARY KEY ((customer_id), sent_at)
) WITH CLUSTERING ORDER BY (sent_at DESC);
GRANT SELECT ON KEYSPACE ecom_notification TO "notification";
GRANT MODIFY ON KEYSPACE ecom_notification TO "notification";
