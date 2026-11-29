-- Only a disposable quickstart MySQL instance executes this initializer.
CREATE DATABASE IF NOT EXISTS dzh3136_go;
USE dzh3136_go;

CREATE TABLE orders (
    id BIGINT NOT NULL PRIMARY KEY,
    revision INT NOT NULL,
    amount_cents BIGINT NOT NULL,
    note VARCHAR(100) NULL,
    updated_at DATETIME NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

INSERT INTO orders (id, revision, amount_cents, note, updated_at)
WITH RECURSIVE numbers AS (
    SELECT 1 AS n
    UNION ALL
    SELECT n + 1 FROM numbers WHERE n < 100
)
SELECT n, 1, n * 100, IF(MOD(n, 10) = 0, NULL, CONCAT('order-', n)),
       '2026-11-28 00:00:00'
FROM numbers;

-- MYSQL_USER=etl is created by the image before initialization scripts.
-- Replace its demo database-wide write grant with the source permissions used
-- for schema reads, the consistent snapshot and the binlog stream.
REVOKE ALL PRIVILEGES, GRANT OPTION FROM 'etl'@'%';
GRANT SELECT, LOCK TABLES ON dzh3136_go.* TO 'etl'@'%';
-- The existing CDC preflight also checks schema discovery privileges.
GRANT RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'etl'@'%';
