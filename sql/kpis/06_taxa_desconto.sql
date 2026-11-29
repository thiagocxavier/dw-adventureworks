-- KPI 06 - Taxa Média de Desconto Concedido, por tipo de promoção
-- Fórmula: SUM(valor_desconto) / SUM(valor_bruto) * 100
CREATE OR REPLACE VIEW dw.vw_kpi06_taxa_desconto AS
SELECT pr.tipo_promocao,
       count(*)                                                                AS qtd_itens,
       round(sum(f.valor_bruto), 2)                                            AS valor_bruto,
       round(sum(f.valor_desconto), 2)                                         AS valor_desconto,
       round(100.0 * sum(f.valor_desconto) / NULLIF(sum(f.valor_bruto), 0), 2) AS taxa_desconto_pct
FROM dw.fato_vendas f
JOIN dw.dim_promocao pr ON pr.sk_promocao = f.sk_promocao
GROUP BY pr.tipo_promocao;
