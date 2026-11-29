-- Extração incremental dos itens de pedido (granularidade da fato).
-- Um item é reextraído quando ele OU o cabeçalho do pedido foram alterados
-- (ex.: mudança de status, data de envio ou frete).
-- O custo unitário vem do histórico de custos vigente na data do pedido.
SELECT
    d.salesorderid              AS pedido_id,
    d.salesorderdetailid        AS item_pedido_id,
    h.orderdate::date           AS data_pedido,
    h.duedate::date             AS data_vencimento,
    h.shipdate::date            AS data_envio,
    h.status                    AS status,
    h.onlineorderflag           AS canal_online,
    h.customerid                AS cliente_id,
    h.salespersonid             AS vendedor_id,
    h.territoryid               AS territorio_id,
    d.productid                 AS produto_id,
    d.specialofferid            AS promocao_id,
    d.orderqty                  AS quantidade,
    d.unitprice                 AS preco_unitario,
    d.unitpricediscount         AS percentual_desconto,
    COALESCE(ch.standardcost, p.standardcost) AS custo_unitario,
    h.subtotal                  AS subtotal_pedido,
    h.freight                   AS frete_pedido,
    h.taxamt                    AS imposto_pedido,
    GREATEST(d.modifieddate, h.modifieddate) AS dt_modificacao_origem
FROM sales.salesorderdetail d
JOIN sales.salesorderheader h ON h.salesorderid = d.salesorderid
JOIN production.product     p ON p.productid    = d.productid
LEFT JOIN LATERAL (
    SELECT pch.standardcost
    FROM production.productcosthistory pch
    WHERE pch.productid = d.productid
      AND h.orderdate >= pch.startdate
      AND (pch.enddate IS NULL OR h.orderdate <= pch.enddate)
    ORDER BY pch.startdate DESC
    LIMIT 1
) ch ON true
WHERE GREATEST(d.modifieddate, h.modifieddate) > %(watermark)s
