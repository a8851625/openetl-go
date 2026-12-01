CREATE DATABASE it11_source;
CREATE TABLE it11_source.orders (
  order_id BIGINT PRIMARY KEY, amount_cents BIGINT NOT NULL, note VARCHAR(64) NULL
);
INSERT INTO it11_source.orders
WITH RECURSIVE n AS (SELECT 1 AS id UNION ALL SELECT id+1 FROM n WHERE id<100)
SELECT id, id*100, IF(MOD(id,10)=0,NULL,CONCAT('order-',id)) FROM n;
CREATE TABLE it11_source.order_items (
  item_id BIGINT PRIMARY KEY, order_id BIGINT NOT NULL, quantity INT NOT NULL
);
INSERT INTO it11_source.order_items
WITH RECURSIVE n AS (SELECT 1 AS id UNION ALL SELECT id+1 FROM n WHERE id<50)
SELECT id, id, 2 FROM n;
CREATE TABLE it11_source.users (
  user_id BIGINT PRIMARY KEY, name VARCHAR(64) NULL
);
INSERT INTO it11_source.users
WITH RECURSIVE n AS (SELECT 1 AS id UNION ALL SELECT id+1 FROM n WHERE id<20)
SELECT id, IF(MOD(id,5)=0,NULL,CONCAT('user-',id)) FROM n;
CREATE TABLE it11_source.ignored (id BIGINT PRIMARY KEY, note VARCHAR(64));
INSERT INTO it11_source.ignored VALUES (1,'must not be selected');
