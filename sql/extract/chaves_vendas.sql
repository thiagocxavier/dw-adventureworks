-- Lista completa das chaves de itens de pedido existentes hoje na origem.
-- Não usa watermark: a coluna modifieddate não registra exclusões, então a
-- única forma de detectá-las é comparar as chaves da origem com as da fato.
-- São só dois inteiros por item, por isso a leitura é leve.
SELECT d.salesorderdetailid AS item_pedido_id,
       d.salesorderid       AS pedido_id
FROM sales.salesorderdetail d
