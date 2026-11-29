-- Executado automaticamente na primeira inicialização do container PostgreSQL.
CREATE DATABASE adventureworks;     -- origem OLTP (carregada via scripts/carregar_adventureworks.ps1)
CREATE DATABASE dw_adventureworks;  -- Data Warehouse (Star Schema)
CREATE DATABASE airflow;            -- metadados do Apache Airflow
