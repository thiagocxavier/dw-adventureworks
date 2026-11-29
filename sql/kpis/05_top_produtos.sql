-- KPI 05 - Top 10 produtos por receita líquida (com participação na receita total)
-- Fórmula: RANK() sobre SUM(valor_liquido) por produto; participação = receita produto / receita total
-- Agrupa pela chave natural (produto_id) para somar todas as versões SCD2 do produto.
CREATE OR REPLACE VIEW dw.vw_kpi05_top_produtos AS
WITH por_produto AS (
    SELECT p.produto_id,
           max(p.nome_produto) FILTER (WHERE p.registro_atual) AS nome_produto,
           max(p.categoria)    FILTER (WHERE p.registro_atual) AS categoria,
           sum(f.quantidade)                                   AS qtd_vendida,
           sum(f.valor_liquido)                                AS receita
    FROM dw.fato_vendas f
    JOIN dw.dim_produto p ON p.sk_produto = f.sk_produto
    GROUP BY p.produto_id
)
SELECT ranking, produto_id, nome_produto, categoria, qtd_vendida,
       round(receita, 2) AS receita_liquida,
       participacao_pct
FROM (
    SELECT pp.*,
           RANK() OVER (ORDER BY pp.receita DESC)                          AS ranking,
           round(100.0 * pp.receita / sum(pp.receita) OVER (), 2)          AS participacao_pct
    FROM por_produto pp
) r
WHERE ranking <= 10;
