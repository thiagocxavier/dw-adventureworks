-- =====================================================================
-- Simulação de movimentação no OLTP para evidenciar a carga INCREMENTAL.
-- Executar no banco "adventureworks" APÓS a primeira carga completa:
--   docker exec -i aw_postgres psql -U postgres -d adventureworks < sql/simulacao/simular_alteracoes_oltp.sql
-- Depois, disparar a DAG aw_dw_etl_incremental novamente e comparar
-- etl_control.log_execucao: só os registros abaixo devem ser processados.
-- =====================================================================
BEGIN;

-- 1) NOVO pedido com 2 itens (gera INSERT na fato)
CREATE TEMP TABLE novo_pedido ON COMMIT DROP AS
SELECT (SELECT max(salesorderid) + 1 FROM sales.salesorderheader) AS salesorderid,
       h.customerid, h.salespersonid, h.territoryid, h.billtoaddressid,
       h.shiptoaddressid, h.shipmethodid, h.onlineorderflag
FROM sales.salesorderheader h
ORDER BY h.salesorderid DESC
LIMIT 1;

INSERT INTO sales.salesorderheader
       (salesorderid, revisionnumber, orderdate, duedate, shipdate, status, onlineorderflag,
        customerid, salespersonid, territoryid, billtoaddressid, shiptoaddressid, shipmethodid,
        subtotal, taxamt, freight, modifieddate)
SELECT salesorderid, 8, current_date, current_date + 12, current_date + 7, 5, onlineorderflag,
       customerid, salespersonid, territoryid, billtoaddressid, shiptoaddressid, shipmethodid,
       0, 0, 0, now()
FROM novo_pedido;

INSERT INTO sales.salesorderdetail
       (salesorderid, salesorderdetailid, orderqty, productid, specialofferid,
        unitprice, unitpricediscount, modifieddate)
SELECT np.salesorderid,
       (SELECT max(salesorderdetailid) FROM sales.salesorderdetail) + row_number() OVER (),
       2, sop.productid, sop.specialofferid, p.listprice, 0, now()
FROM novo_pedido np
CROSS JOIN LATERAL (
    SELECT sop.productid, sop.specialofferid
    FROM sales.specialofferproduct sop
    JOIN production.product pr ON pr.productid = sop.productid
    WHERE sop.specialofferid = 1 AND pr.listprice > 0
    ORDER BY sop.productid
    LIMIT 2
) sop
JOIN production.product p ON p.productid = sop.productid;

UPDATE sales.salesorderheader h
SET subtotal = x.subtotal,
    taxamt   = round(x.subtotal * 0.08, 4),
    freight  = round(x.subtotal * 0.025, 4)
FROM (SELECT salesorderid, sum(orderqty * unitprice * (1 - unitpricediscount)) AS subtotal
      FROM sales.salesorderdetail GROUP BY salesorderid) x
WHERE x.salesorderid = h.salesorderid
  AND h.salesorderid = (SELECT salesorderid FROM novo_pedido);

-- 2) ALTERAÇÃO de preço de um produto (gera nova versão SCD2 na dim_produto)
UPDATE production.product
SET listprice = round(listprice * 1.10, 2), modifieddate = now()
WHERE productid = (SELECT min(productid) FROM production.product WHERE listprice > 0);

-- 3) ALTERAÇÃO cadastral de uma pessoa/cliente (gera UPDATE SCD1 na dim_cliente)
UPDATE person.person
SET lastname = lastname || ' (atualizado)', modifieddate = now()
WHERE businessentityid = (SELECT min(personid) FROM sales.customer WHERE personid IS NOT NULL AND storeid IS NULL);

-- 4) ALTERAÇÃO de status de um pedido antigo (reprocessa só os itens desse pedido na fato)
UPDATE sales.salesorderheader
SET status = 6, modifieddate = now()   -- 6 = Cancelado
WHERE salesorderid = (SELECT min(salesorderid) FROM sales.salesorderheader);

COMMIT;
