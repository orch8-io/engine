-- Rollback for 029_circuit_breakers
DROP INDEX IF EXISTS idx_circuit_breakers_open;
DROP TABLE IF EXISTS circuit_breakers CASCADE;
