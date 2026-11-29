-- Carga incremental da dim_promocao - SCD tipo 1.
INSERT INTO dw.dim_promocao AS d
       (promocao_id, descricao, tipo_promocao, categoria_promocao, percentual_desconto,
        data_inicio, data_fim, qtd_minima, qtd_maxima, hash_atributos, dt_modificacao_origem)
SELECT s.promocao_id, s.descricao, s.tipo_promocao, s.categoria_promocao, s.percentual_desconto,
       s.data_inicio, s.data_fim, s.qtd_minima, s.qtd_maxima,
       md5(concat_ws('|', s.descricao, s.tipo_promocao, s.categoria_promocao,
                          s.percentual_desconto::text, COALESCE(s.data_inicio::text, '~'),
                          COALESCE(s.data_fim::text, '~'), COALESCE(s.qtd_minima::text, '~'),
                          COALESCE(s.qtd_maxima::text, '~'))),
       s.dt_modificacao_origem
FROM staging.stg_promocao s
ON CONFLICT (promocao_id) DO UPDATE SET
    descricao             = EXCLUDED.descricao,
    tipo_promocao         = EXCLUDED.tipo_promocao,
    categoria_promocao    = EXCLUDED.categoria_promocao,
    percentual_desconto   = EXCLUDED.percentual_desconto,
    data_inicio           = EXCLUDED.data_inicio,
    data_fim              = EXCLUDED.data_fim,
    qtd_minima            = EXCLUDED.qtd_minima,
    qtd_maxima            = EXCLUDED.qtd_maxima,
    hash_atributos        = EXCLUDED.hash_atributos,
    dt_modificacao_origem = EXCLUDED.dt_modificacao_origem,
    dt_atualizacao        = now()
WHERE d.hash_atributos IS DISTINCT FROM EXCLUDED.hash_atributos;
