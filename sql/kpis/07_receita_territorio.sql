-- KPI 07 - Participação da Receita por Território
-- Fórmula: SUM(valor_liquido do território) / SUM(valor_liquido total) * 100
CREATE OR REPLACE VIEW dw.vw_kpi07_receita_territorio AS
SELECT t.grupo,
       t.pais,
       t.nome_territorio,
       round(sum(f.valor_liquido), 2)                                          AS receita_liquida,
       round(100.0 * sum(f.valor_liquido) / sum(sum(f.valor_liquido)) OVER (), 2) AS participacao_pct,
       count(DISTINCT f.sk_cliente)                                            AS clientes_ativos
FROM dw.fato_vendas f
JOIN dw.dim_territorio t ON t.sk_territorio = f.sk_territorio
GROUP BY t.grupo, t.pais, t.nome_territorio;
