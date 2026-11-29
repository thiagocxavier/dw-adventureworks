-- Carga incremental da dim_territorio - SCD tipo 1.
INSERT INTO dw.dim_territorio AS d
       (territorio_id, nome_territorio, codigo_pais, pais, grupo, hash_atributos, dt_modificacao_origem)
SELECT s.territorio_id, s.nome_territorio, s.codigo_pais, s.pais, s.grupo,
       md5(concat_ws('|', s.nome_territorio, s.codigo_pais, s.pais, s.grupo)),
       s.dt_modificacao_origem
FROM staging.stg_territorio s
ON CONFLICT (territorio_id) DO UPDATE SET
    nome_territorio       = EXCLUDED.nome_territorio,
    codigo_pais           = EXCLUDED.codigo_pais,
    pais                  = EXCLUDED.pais,
    grupo                 = EXCLUDED.grupo,
    hash_atributos        = EXCLUDED.hash_atributos,
    dt_modificacao_origem = EXCLUDED.dt_modificacao_origem,
    dt_atualizacao        = now()
WHERE d.hash_atributos IS DISTINCT FROM EXCLUDED.hash_atributos;
