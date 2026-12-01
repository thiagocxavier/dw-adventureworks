-- =====================================================================
-- 06 - View base dos indicadores: vendas válidas
-- Junta a fato com a dimensão canal e descarta pedidos cancelados ou
-- rejeitados, que não representam receita. Todos os KPIs e análises
-- leem desta view, então a regra fica em um só lugar.
-- =====================================================================
CREATE OR REPLACE VIEW dw.vw_vendas AS
SELECT f.*,
       c.nome_canal AS canal_venda
FROM dw.fato_vendas f
JOIN dw.dim_canal c ON c.sk_canal = f.sk_canal
WHERE f.status_pedido NOT IN ('Cancelado', 'Rejeitado');
