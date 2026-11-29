-- =====================================================================
-- Reconhecimento de padrões nos dados do DW (consultas analíticas)
-- Executar no banco dw_adventureworks.
-- =====================================================================

-- P1 - Sazonalidade: índice sazonal = receita do mês / média mensal do ano.
--      Valores > 1 indicam meses acima da média (picos de venda).
SELECT ano, mes, nome_mes,
       receita_liquida,
       round(receita_liquida / avg(receita_liquida) OVER (PARTITION BY ano), 3) AS indice_sazonal
FROM dw.vw_kpi01_receita_liquida
ORDER BY ano, mes;

-- P2 - Recorrência de clientes: distribuição de clientes por número de pedidos.
WITH pedidos_cliente AS (
    SELECT sk_cliente, count(DISTINCT pedido_id) AS qtd_pedidos, sum(valor_liquido) AS receita
    FROM dw.fato_vendas
    GROUP BY sk_cliente
)
SELECT CASE WHEN qtd_pedidos = 1 THEN '1 pedido'
            WHEN qtd_pedidos BETWEEN 2 AND 3 THEN '2-3 pedidos'
            WHEN qtd_pedidos BETWEEN 4 AND 10 THEN '4-10 pedidos'
            ELSE 'mais de 10 pedidos' END             AS faixa,
       count(*)                                       AS clientes,
       round(100.0 * count(*) / sum(count(*)) OVER (), 2)    AS clientes_pct,
       round(100.0 * sum(receita) / sum(sum(receita)) OVER (), 2) AS receita_pct
FROM pedidos_cliente
GROUP BY 1
ORDER BY min(qtd_pedidos);

-- P3 - Análise de cesta (market basket): pares de subcategorias compradas no mesmo pedido.
WITH itens AS (
    SELECT DISTINCT f.pedido_id, p.subcategoria
    FROM dw.fato_vendas f
    JOIN dw.dim_produto p ON p.sk_produto = f.sk_produto
), total AS (SELECT count(DISTINCT pedido_id) AS n FROM itens)
SELECT a.subcategoria AS subcategoria_a,
       b.subcategoria AS subcategoria_b,
       count(*)       AS pedidos_juntos,
       round(100.0 * count(*) / (SELECT n FROM total), 2) AS suporte_pct
FROM itens a
JOIN itens b ON b.pedido_id = a.pedido_id AND a.subcategoria < b.subcategoria
GROUP BY a.subcategoria, b.subcategoria
ORDER BY pedidos_juntos DESC
LIMIT 15;

-- P4 - Curva ABC (Pareto) de produtos: quantos produtos geram 80% da receita.
WITH receita_produto AS (
    SELECT p.produto_id, sum(f.valor_liquido) AS receita
    FROM dw.fato_vendas f JOIN dw.dim_produto p ON p.sk_produto = f.sk_produto
    GROUP BY p.produto_id
), acumulado AS (
    SELECT produto_id, receita,
           sum(receita) OVER (ORDER BY receita DESC) / sum(receita) OVER () AS perc_acumulado
    FROM receita_produto
)
SELECT CASE WHEN perc_acumulado <= 0.80 THEN 'A'
            WHEN perc_acumulado <= 0.95 THEN 'B'
            ELSE 'C' END                AS classe_abc,
       count(*)                         AS qtd_produtos,
       round(sum(receita), 2)           AS receita
FROM acumulado
GROUP BY 1
ORDER BY 1;
