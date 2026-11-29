-- KPI 08 - Desempenho de Vendedores (receita e ranking anual) - apenas canal Revenda
-- Fórmula: SUM(valor_liquido) por vendedor/ano; DENSE_RANK() dentro de cada ano
CREATE OR REPLACE VIEW dw.vw_kpi08_ranking_vendedores AS
SELECT t.ano,
       v.nome_vendedor,
       v.territorio_vendedor,
       count(DISTINCT f.pedido_id)                                               AS qtd_pedidos,
       round(sum(f.valor_liquido), 2)                                            AS receita_liquida,
       DENSE_RANK() OVER (PARTITION BY t.ano ORDER BY sum(f.valor_liquido) DESC) AS ranking_ano
FROM dw.fato_vendas f
JOIN dw.dim_tempo    t ON t.sk_tempo    = f.sk_data_pedido
JOIN dw.dim_vendedor v ON v.sk_vendedor = f.sk_vendedor
WHERE f.sk_vendedor <> -1
GROUP BY t.ano, v.nome_vendedor, v.territorio_vendedor;
