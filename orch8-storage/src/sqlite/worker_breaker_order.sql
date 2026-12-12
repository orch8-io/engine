WITH numbered AS (
 SELECT id,ROW_NUMBER() OVER(PARTITION BY tenant_id,json_extract(record,'$.scope.handler') ORDER BY created_at,id) AS generation FROM worker_report_intents
)
UPDATE worker_report_intents SET breaker_generation=(SELECT generation FROM numbered n WHERE n.id=worker_report_intents.id);
INSERT INTO circuit_breaker_order(tenant_id,handler,allocated_generation)
SELECT tenant_id,json_extract(record,'$.scope.handler'),MAX(breaker_generation) FROM worker_report_intents GROUP BY tenant_id,json_extract(record,'$.scope.handler');
INSERT INTO circuit_breaker_order(tenant_id,handler,allocated_generation,applied_generation)
SELECT tenant_id,handler,1,1 FROM circuit_breakers WHERE 1
ON CONFLICT(tenant_id,handler) DO UPDATE SET allocated_generation=circuit_breaker_order.allocated_generation+1,applied_generation=circuit_breaker_order.allocated_generation+1;
