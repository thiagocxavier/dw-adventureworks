-- Extração incremental de promoções (special offers).
SELECT
    so.specialofferid        AS promocao_id,
    so.description           AS descricao,
    so.type                  AS tipo_promocao,
    so.category              AS categoria_promocao,
    so.discountpct           AS percentual_desconto,
    so.startdate::date       AS data_inicio,
    so.enddate::date         AS data_fim,
    so.minqty                AS qtd_minima,
    so.maxqty                AS qtd_maxima,
    so.modifieddate          AS dt_modificacao_origem
FROM sales.specialoffer so
WHERE so.modifieddate > %(watermark)s
