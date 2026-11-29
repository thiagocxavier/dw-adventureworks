-- KPI 09 - Mix de Canal de Vendas (Online x Revenda), por ano
-- Fórmula: SUM(valor_liquido do canal) / SUM(valor_liquido do ano) * 100
CREATE OR REPLACE VIEW dw.vw_kpi09_mix_canal AS
SELECT t.ano,
       f.canal_venda,
       count(DISTINCT f.pedido_id)                                                   AS qtd_pedidos,
       round(sum(f.valor_liquido), 2)                                                AS receita_liquida,
       round(100.0 * sum(f.valor_liquido)
             / sum(sum(f.valor_liquido)) OVER (PARTITION BY t.ano), 2)               AS participacao_receita_pct,
       round(100.0 * count(DISTINCT f.pedido_id)
             / sum(count(DISTINCT f.pedido_id)) OVER (PARTITION BY t.ano), 2)        AS participacao_pedidos_pct
FROM dw.fato_vendas f
JOIN dw.dim_tempo t ON t.sk_tempo = f.sk_data_pedido
GROUP BY t.ano, f.canal_venda;
