-- Reinicia o DW para uma nova carga completa (uso em desenvolvimento).
-- Executar no banco dw_adventureworks e depois rodar sql/ddl/05_membros_desconhecidos.sql
-- (ou a DAG aw_dw_criar_estrutura).
TRUNCATE dw.fato_vendas, dw.dim_cliente, dw.dim_produto, dw.dim_territorio,
         dw.dim_vendedor, dw.dim_promocao RESTART IDENTITY;
UPDATE etl_control.watermark SET ultimo_valor = '1900-01-01', atualizado_em = now();
TRUNCATE etl_control.log_execucao;
