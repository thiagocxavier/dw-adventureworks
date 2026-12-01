-- =====================================================================
-- 01 - Schemas e tabelas de controle da carga incremental
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS staging;      -- área de preparação (dados extraídos do OLTP)
CREATE SCHEMA IF NOT EXISTS dw;           -- modelo dimensional (Star Schema)
CREATE SCHEMA IF NOT EXISTS etl_control;  -- metadados da ETL (watermarks e logs)

-- Watermark: maior data de modificação (modifieddate) já processada por entidade.
CREATE TABLE IF NOT EXISTS etl_control.watermark (
    entidade       varchar(50) PRIMARY KEY,
    ultimo_valor   timestamp   NOT NULL DEFAULT '1900-01-01 00:00:00',
    atualizado_em  timestamp   NOT NULL DEFAULT now()
);

INSERT INTO etl_control.watermark (entidade)
VALUES ('cliente'), ('produto'), ('territorio'), ('vendedor'), ('promocao'), ('vendas')
ON CONFLICT (entidade) DO NOTHING;

-- Log de cada execução da pipeline, por entidade.
CREATE TABLE IF NOT EXISTS etl_control.log_execucao (
    id                  bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id              varchar(250) NOT NULL,
    entidade            varchar(50)  NOT NULL,
    linhas_extraidas    integer      NOT NULL,
    watermark_anterior  timestamp,
    watermark_novo      timestamp,
    executado_em        timestamp    NOT NULL DEFAULT now()
);

-- Auditoria (colunas adicionadas depois; IF NOT EXISTS mantém o script idempotente)
--   modo             : 'completa' (primeira carga) ou 'incremental'
--   linhas_gravadas  : linhas inseridas ou atualizadas na tabela de destino nesta execução
--   linhas_excluidas : itens removidos da fato por terem sido apagados na origem
ALTER TABLE etl_control.log_execucao ADD COLUMN IF NOT EXISTS modo             varchar(12);
ALTER TABLE etl_control.log_execucao ADD COLUMN IF NOT EXISTS linhas_gravadas  integer;
ALTER TABLE etl_control.log_execucao ADD COLUMN IF NOT EXISTS linhas_excluidas integer NOT NULL DEFAULT 0;
