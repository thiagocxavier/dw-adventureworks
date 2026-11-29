-- Carga incremental da dim_cliente - SCD tipo 1 (sobrescreve atributos alterados).
-- O hash evita UPDATEs desnecessários quando o registro chegou sem mudança real.
INSERT INTO dw.dim_cliente AS d
       (cliente_id, tipo_cliente, nome_cliente, cidade, estado, pais, hash_atributos, dt_modificacao_origem)
SELECT s.cliente_id,
       s.tipo_cliente,
       s.nome_cliente,
       s.cidade,
       s.estado,
       s.pais,
       md5(concat_ws('|', s.tipo_cliente, s.nome_cliente, COALESCE(s.cidade, '~'),
                          COALESCE(s.estado, '~'), COALESCE(s.pais, '~'))),
       s.dt_modificacao_origem
FROM staging.stg_cliente s
ON CONFLICT (cliente_id) DO UPDATE SET
    tipo_cliente          = EXCLUDED.tipo_cliente,
    nome_cliente          = EXCLUDED.nome_cliente,
    cidade                = EXCLUDED.cidade,
    estado                = EXCLUDED.estado,
    pais                  = EXCLUDED.pais,
    hash_atributos        = EXCLUDED.hash_atributos,
    dt_modificacao_origem = EXCLUDED.dt_modificacao_origem,
    dt_atualizacao        = now()
WHERE d.hash_atributos IS DISTINCT FROM EXCLUDED.hash_atributos;
