-- Carga incremental da dim_vendedor - SCD tipo 1.
INSERT INTO dw.dim_vendedor AS d
       (vendedor_id, nome_vendedor, cargo, data_contratacao, genero, cota_vendas,
        percentual_comissao, territorio_vendedor, hash_atributos, dt_modificacao_origem)
SELECT s.vendedor_id, s.nome_vendedor, s.cargo, s.data_contratacao, s.genero, s.cota_vendas,
       s.percentual_comissao, s.territorio_vendedor,
       md5(concat_ws('|', s.nome_vendedor, COALESCE(s.cargo, '~'), COALESCE(s.data_contratacao::text, '~'),
                          COALESCE(s.genero, '~'), COALESCE(s.cota_vendas::text, '~'),
                          COALESCE(s.percentual_comissao::text, '~'), s.territorio_vendedor)),
       s.dt_modificacao_origem
FROM staging.stg_vendedor s
ON CONFLICT (vendedor_id) DO UPDATE SET
    nome_vendedor         = EXCLUDED.nome_vendedor,
    cargo                 = EXCLUDED.cargo,
    data_contratacao      = EXCLUDED.data_contratacao,
    genero                = EXCLUDED.genero,
    cota_vendas           = EXCLUDED.cota_vendas,
    percentual_comissao   = EXCLUDED.percentual_comissao,
    territorio_vendedor   = EXCLUDED.territorio_vendedor,
    hash_atributos        = EXCLUDED.hash_atributos,
    dt_modificacao_origem = EXCLUDED.dt_modificacao_origem,
    dt_atualizacao        = now()
WHERE d.hash_atributos IS DISTINCT FROM EXCLUDED.hash_atributos;
