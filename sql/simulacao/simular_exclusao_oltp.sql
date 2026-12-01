-- =====================================================================
-- Simulação de EXCLUSÃO no OLTP para evidenciar a remoção na fato.
-- Apaga o pedido mais recente (e seus itens) do banco "adventureworks".
--   Get-Content sql\simulacao\simular_exclusao_oltp.sql | docker exec -i aw_postgres psql -U postgres -d adventureworks
-- Depois, disparar a DAG aw_dw_etl_incremental: a tarefa fato.remover_excluidos
-- deve remover da fato os itens desse pedido, e etl_control.log_execucao
-- registra a quantidade em linhas_excluidas.
-- =====================================================================
BEGIN;

CREATE TEMP TABLE pedido_excluido ON COMMIT DROP AS
SELECT max(salesorderid) AS salesorderid FROM sales.salesorderheader;

SELECT salesorderid AS pedido_que_sera_excluido,
       (SELECT count(*) FROM sales.salesorderdetail d WHERE d.salesorderid = p.salesorderid) AS itens
FROM pedido_excluido p;

DELETE FROM sales.salesorderheadersalesreason WHERE salesorderid = (SELECT salesorderid FROM pedido_excluido);
DELETE FROM sales.salesorderdetail            WHERE salesorderid = (SELECT salesorderid FROM pedido_excluido);
DELETE FROM sales.salesorderheader            WHERE salesorderid = (SELECT salesorderid FROM pedido_excluido);

COMMIT;
