-- KPI 01 - Receita Líquida (mensal)
-- Fórmula: SUM(valor_liquido) = SUM(quantidade * preço unitário * (1 - % desconto))
CREATE OR REPLACE VIEW dw.vw_kpi01_receita_liquida AS
SELECT t.ano,
       t.mes,
       t.nome_mes,
       t.ano_mes,
       round(sum(f.valor_liquido), 2)   AS receita_liquida,
       count(DISTINCT f.pedido_id)      AS qtd_pedidos,
       sum(f.quantidade)                AS qtd_itens
FROM dw.fato_vendas f
JOIN dw.dim_tempo t ON t.sk_tempo = f.sk_data_pedido
GROUP BY t.ano, t.mes, t.nome_mes, t.ano_mes;

-- Consulta de exemplo (totais anuais):
-- SELECT ano, sum(receita_liquida) AS receita_anual FROM dw.vw_kpi01_receita_liquida GROUP BY ano ORDER BY ano;
