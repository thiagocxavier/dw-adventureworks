-- Extração incremental de territórios de venda.
SELECT
    st.territoryid                               AS territorio_id,
    st.name                                      AS nome_territorio,
    st.countryregioncode                         AS codigo_pais,
    cr.name                                      AS pais,
    st."group"                                   AS grupo,
    GREATEST(st.modifieddate, cr.modifieddate)   AS dt_modificacao_origem
FROM sales.salesterritory st
JOIN person.countryregion cr ON cr.countryregioncode = st.countryregioncode
WHERE GREATEST(st.modifieddate, cr.modifieddate) > %(watermark)s
