-- KPI 10 - Prazo Médio de Envio e Taxa de Entrega no Prazo (OTD), por ano e canal
-- Fórmulas: AVG(data_envio - data_pedido) por pedido;
--           pedidos com data_envio <= data_vencimento / pedidos enviados * 100
CREATE OR REPLACE VIEW dw.vw_kpi10_prazo_envio AS
WITH pedidos AS (
    SELECT DISTINCT f.pedido_id, f.canal_venda,
           tp.ano, tp.data AS data_pedido, tv.data AS data_vencimento, te.data AS data_envio
    FROM dw.fato_vendas f
    JOIN dw.dim_tempo tp ON tp.sk_tempo = f.sk_data_pedido
    JOIN dw.dim_tempo tv ON tv.sk_tempo = f.sk_data_vencimento
    JOIN dw.dim_tempo te ON te.sk_tempo = f.sk_data_envio
    WHERE f.sk_data_envio <> -1
)
SELECT ano,
       canal_venda,
       count(*)                                                                    AS pedidos_enviados,
       round(avg(data_envio - data_pedido), 2)                                     AS prazo_medio_envio_dias,
       round(100.0 * count(*) FILTER (WHERE data_envio <= data_vencimento) / count(*), 2) AS entrega_no_prazo_pct
FROM pedidos
GROUP BY ano, canal_venda;
