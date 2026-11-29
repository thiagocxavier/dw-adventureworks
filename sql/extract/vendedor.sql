-- Extração incremental de vendedores (salesperson + employee + person).
SELECT
    sp.businessentityid                          AS vendedor_id,
    concat_ws(' ', p.firstname, p.lastname)      AS nome_vendedor,
    e.jobtitle                                   AS cargo,
    e.hiredate::date                             AS data_contratacao,
    e.gender                                     AS genero,
    sp.salesquota                                AS cota_vendas,
    sp.commissionpct                             AS percentual_comissao,
    COALESCE(st.name, 'Sem território')          AS territorio_vendedor,
    GREATEST(sp.modifieddate, e.modifieddate, p.modifieddate) AS dt_modificacao_origem
FROM sales.salesperson sp
JOIN humanresources.employee e ON e.businessentityid = sp.businessentityid
JOIN person.person           p ON p.businessentityid = sp.businessentityid
LEFT JOIN sales.salesterritory st ON st.territoryid = sp.territoryid
WHERE GREATEST(sp.modifieddate, e.modifieddate, p.modifieddate) > %(watermark)s
