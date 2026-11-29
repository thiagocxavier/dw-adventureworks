-- KPI 04 - Margem Bruta (%) por categoria e ano
-- Fórmula: SUM(valor_liquido - custo_total) / SUM(valor_liquido) * 100
CREATE OR REPLACE VIEW dw.vw_kpi04_margem_bruta AS
SELECT t.ano,
       p.categoria,
       round(sum(f.valor_liquido), 2)                                          AS receita_liquida,
       round(sum(f.custo_total), 2)                                            AS custo_total,
       round(sum(f.margem_bruta), 2)                                           AS margem_bruta,
       round(100.0 * sum(f.margem_bruta) / NULLIF(sum(f.valor_liquido), 0), 2) AS margem_bruta_pct
FROM dw.fato_vendas f
JOIN dw.dim_tempo   t ON t.sk_tempo   = f.sk_data_pedido
JOIN dw.dim_produto p ON p.sk_produto = f.sk_produto
GROUP BY t.ano, p.categoria;
