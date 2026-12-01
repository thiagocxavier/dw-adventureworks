-- KPI 02 - Crescimento da Receita Ano contra Ano (YoY), por mês
-- Fórmula: (receita do mês - receita do mesmo mês no ano anterior) / receita do mesmo mês no ano anterior
-- Comparar mês a mês evita distorção dos anos incompletos da base.
CREATE OR REPLACE VIEW dw.vw_kpi02_crescimento_yoy AS
WITH mensal AS (
    SELECT t.ano, t.mes, t.ano_mes, sum(f.valor_liquido) AS receita
    FROM dw.vw_vendas f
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

-- Complemento do KPI 02 - Crescimento mês contra mês anterior
-- Usa um calendário contínuo: meses sem venda aparecem com receita 0,
-- em vez de sumirem e distorcerem a comparação com o mês anterior.
CREATE OR REPLACE VIEW dw.vw_kpi02_crescimento_mensal AS
WITH limites AS (
    SELECT min(t.data) AS inicio, max(t.data) AS fim
    FROM dw.vw_vendas f
    JOIN dw.dim_tempo t ON t.sk_tempo = f.sk_data_pedido
), calendario AS (
    SELECT DISTINCT t.ano, t.mes, t.ano_mes
    FROM dw.dim_tempo t, limites l
    WHERE t.data BETWEEN date_trunc('month', l.inicio) AND l.fim
), vendas AS (
    SELECT t.ano_mes, sum(f.valor_liquido) AS receita
    FROM dw.vw_vendas f
    JOIN dw.dim_tempo t ON t.sk_tempo = f.sk_data_pedido
    GROUP BY t.ano_mes
), mensal AS (
    SELECT c.ano, c.mes, c.ano_mes, COALESCE(v.receita, 0) AS receita
    FROM calendario c
    LEFT JOIN vendas v ON v.ano_mes = c.ano_mes
)
SELECT ano,
       mes,
       ano_mes,
       round(receita, 2)                                   AS receita_mes,
       round(lag(receita) OVER w, 2)                       AS receita_mes_anterior,
       round(100.0 * (receita - lag(receita) OVER w)
             / NULLIF(lag(receita) OVER w, 0), 2)          AS crescimento_mensal_pct
FROM mensal
WINDOW w AS (ORDER BY ano_mes);
