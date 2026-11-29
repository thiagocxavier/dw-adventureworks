-- Extração incremental de clientes (OLTP AdventureWorks).
-- Parâmetro: %(watermark)s = último modifieddate processado.
-- Um cliente é reextraído se ele, a pessoa ou a loja associada foram alterados.
SELECT
    c.customerid AS cliente_id,
    CASE WHEN c.storeid IS NOT NULL THEN 'Loja (Revenda)' ELSE 'Pessoa Física' END AS tipo_cliente,
    COALESCE(s.name, concat_ws(' ', p.firstname, p.lastname), 'Cliente ' || c.customerid) AS nome_cliente,
    ender.cidade,
    ender.estado,
    ender.pais,
    GREATEST(c.modifieddate, p.modifieddate, s.modifieddate) AS dt_modificacao_origem
FROM sales.customer c
LEFT JOIN person.person p ON p.businessentityid = c.personid
LEFT JOIN sales.store   s ON s.businessentityid = c.storeid
LEFT JOIN LATERAL (
    SELECT a.city AS cidade, sp.name AS estado, cr.name AS pais
    FROM person.businessentityaddress bea
    JOIN person.address        a  ON a.addressid = bea.addressid
    JOIN person.stateprovince  sp ON sp.stateprovinceid = a.stateprovinceid
    JOIN person.countryregion  cr ON cr.countryregioncode = sp.countryregioncode
    WHERE bea.businessentityid = COALESCE(c.storeid, c.personid)
    ORDER BY bea.addresstypeid, bea.addressid
    LIMIT 1
) ender ON true
WHERE GREATEST(c.modifieddate, p.modifieddate, s.modifieddate) > %(watermark)s
