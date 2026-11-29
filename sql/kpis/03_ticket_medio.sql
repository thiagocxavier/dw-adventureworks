-- KPI 03 - Ticket Médio por pedido (por ano e canal)
-- Fórmula: SUM(valor_liquido) / COUNT(DISTINCT pedido_id)
CREATE OR REPLACE VIEW dw.vw_kpi03_ticket_medio AS
SELECT t.ano,
       f.canal_venda,
       count(DISTINCT f.pedido_id)                                        AS qtd_pedidos,
       round(sum(f.valor_liquido), 2)                                     AS receita_liquida,
       round(sum(f.valor_liquido) / NULLIF(count(DISTINCT f.pedido_id), 0), 2) AS ticket_medio
FROM dw.fato_vendas f
JOIN dw.dim_tempo t ON t.sk_tempo = f.sk_data_pedido
GROUP BY t.ano, f.canal_venda;
