-- Carga incremental da dim_produto - SCD tipo 2 (mantém histórico de versões).
-- Uma nova versão é criada quando qualquer atributo descritivo/preço/custo muda.

-- 0) Hash dos atributos rastreados no delta extraído
UPDATE staging.stg_produto
SET hash_atributos = md5(concat_ws('|',
        nome_produto, COALESCE(numero_produto, '~'), cor, tamanho, linha_produto, classe, estilo,
        subcategoria, categoria, modelo, custo_padrao::text, preco_lista::text,
        COALESCE(fabricacao_propria::text, '~'), COALESCE(dias_fabricacao::text, '~'),
        COALESCE(data_inicio_venda::text, '~'), COALESCE(data_fim_venda::text, '~')));

-- 1) Versão criada hoje e alterada de novo no mesmo dia: corrige no lugar
UPDATE dw.dim_produto d
SET nome_produto = s.nome_produto, numero_produto = s.numero_produto, cor = s.cor,
    tamanho = s.tamanho, linha_produto = s.linha_produto, classe = s.classe, estilo = s.estilo,
    subcategoria = s.subcategoria, categoria = s.categoria, modelo = s.modelo,
    custo_padrao = s.custo_padrao, preco_lista = s.preco_lista,
    fabricacao_propria = s.fabricacao_propria, dias_fabricacao = s.dias_fabricacao,
    data_inicio_venda = s.data_inicio_venda, data_fim_venda = s.data_fim_venda,
    hash_atributos = s.hash_atributos, dt_modificacao_origem = s.dt_modificacao_origem,
    dt_atualizacao = now()
FROM staging.stg_produto s
WHERE d.produto_id = s.produto_id
  AND d.registro_atual
  AND d.data_inicio_vigencia = current_date
  AND d.hash_atributos IS DISTINCT FROM s.hash_atributos;

-- 2) Encerra a vigência da versão atual dos produtos que mudaram
UPDATE dw.dim_produto d
SET data_fim_vigencia = current_date - 1,
    registro_atual    = false,
    dt_atualizacao    = now()
FROM staging.stg_produto s
WHERE d.produto_id = s.produto_id
  AND d.registro_atual
  AND d.hash_atributos IS DISTINCT FROM s.hash_atributos;

-- 3) Insere produtos novos (vigência desde 1900) e novas versões (vigência a partir de hoje)
INSERT INTO dw.dim_produto
       (produto_id, nome_produto, numero_produto, cor, tamanho, linha_produto, classe, estilo,
        subcategoria, categoria, modelo, custo_padrao, preco_lista, fabricacao_propria,
        dias_fabricacao, data_inicio_venda, data_fim_venda, hash_atributos,
        data_inicio_vigencia, data_fim_vigencia, versao, registro_atual, dt_modificacao_origem)
SELECT s.produto_id, s.nome_produto, s.numero_produto, s.cor, s.tamanho, s.linha_produto,
       s.classe, s.estilo, s.subcategoria, s.categoria, s.modelo, s.custo_padrao, s.preco_lista,
       s.fabricacao_propria, s.dias_fabricacao, s.data_inicio_venda, s.data_fim_venda,
       s.hash_atributos,
       CASE WHEN h.ultima_versao IS NULL THEN DATE '1900-01-01' ELSE current_date END,
       DATE '9999-12-31',
       COALESCE(h.ultima_versao, 0) + 1,
       true,
       s.dt_modificacao_origem
FROM staging.stg_produto s
LEFT JOIN (
    SELECT produto_id, max(versao) AS ultima_versao
    FROM dw.dim_produto
    GROUP BY produto_id
) h ON h.produto_id = s.produto_id
WHERE NOT EXISTS (
    SELECT 1 FROM dw.dim_produto d
    WHERE d.produto_id = s.produto_id AND d.registro_atual
);
