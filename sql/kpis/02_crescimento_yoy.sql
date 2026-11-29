-- KPI 02 - Crescimento da Receita Ano contra Ano (YoY), por mês
-- Fórmula: (receita do mês - receita do mesmo mês no ano anterior) / receita do mesmo mês no ano anterior
-- Comparar mês a mês evita distorção dos anos incompletos da base (2011 e 2014).
CREATE OR REPLACE VIEW dw.vw_kpi02_crescimento_yoy AS
WITH mensal AS (
    SELECT t.ano, t.mes, t.ano_mes, sum(f.valor_liquido) AS receita
    FROM dw.fato_vendas f
    JOIN dw.dim_tempo t ON t.sk_tempo = f.sk_data_pedido
    GROUP BY t.ano, t.mes, t.ano_mes
)
SELECT m.ano,
       m.mes,
       m.ano_mes,
       round(m.receita, 2)                                                AS receita_mes,
       round(a.receita, 2)                                                AS receita_mesmo_mes_ano_anterior,
       round(100.0 * (m.receita - a.receita) / NULLIF(a.receita, 0), 2)   AS crescimento_yoy_pct
FROM mensal m
LEFT JOIN mensal a ON a.ano = m.ano - 1 AND a.mes = m.mes;
