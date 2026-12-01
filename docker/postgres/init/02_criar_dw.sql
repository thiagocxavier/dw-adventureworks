-- Cria a estrutura do Data Warehouse no banco dw_adventureworks.
-- Os mesmos scripts podem ser reexecutados pela DAG aw_dw_criar_estrutura (são idempotentes).
\connect dw_adventureworks
\i /ddl/01_schemas_controle.sql
\i /ddl/02_staging.sql
\i /ddl/03_dimensoes.sql
\i /ddl/04_fato.sql
\i /ddl/05_membros_desconhecidos.sql
\i /ddl/06_vendas_validas.sql
