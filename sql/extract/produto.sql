-- Extração incremental de produtos, já desnormalizando subcategoria, categoria e modelo.
SELECT
    p.productid                                   AS produto_id,
    p.name                                        AS nome_produto,
    p.productnumber                               AS numero_produto,
    COALESCE(p.color, 'N/A')                      AS cor,
    COALESCE(p.size, 'N/A')                       AS tamanho,
    CASE upper(trim(p.productline))
        WHEN 'R' THEN 'Road'
        WHEN 'M' THEN 'Mountain'
        WHEN 'T' THEN 'Touring'
        WHEN 'S' THEN 'Standard'
        ELSE 'N/A'
    END                                           AS linha_produto,
    COALESCE(trim(p.class), 'N/A')                AS classe,
    COALESCE(trim(p.style), 'N/A')                AS estilo,
    COALESCE(sc.name, 'Sem subcategoria')         AS subcategoria,
    COALESCE(pc.name, 'Sem categoria')            AS categoria,
    COALESCE(pm.name, 'N/A')                      AS modelo,
    p.standardcost                                AS custo_padrao,
    p.listprice                                   AS preco_lista,
    p.makeflag                                    AS fabricacao_propria,
    p.daystomanufacture                           AS dias_fabricacao,
    p.sellstartdate::date                         AS data_inicio_venda,
    p.sellenddate::date                           AS data_fim_venda,
    GREATEST(p.modifieddate, sc.modifieddate, pc.modifieddate, pm.modifieddate) AS dt_modificacao_origem
FROM production.product p
LEFT JOIN production.productsubcategory sc ON sc.productsubcategoryid = p.productsubcategoryid
LEFT JOIN production.productcategory    pc ON pc.productcategoryid    = sc.productcategoryid
LEFT JOIN production.productmodel       pm ON pm.productmodelid       = p.productmodelid
WHERE GREATEST(p.modifieddate, sc.modifieddate, pc.modifieddate, pm.modifieddate) > %(watermark)s
