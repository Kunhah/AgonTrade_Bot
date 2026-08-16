-- trading_history moved back to Cassandra; remove obsolete Postgres table.
DROP TABLE IF EXISTS trading_history CASCADE;
