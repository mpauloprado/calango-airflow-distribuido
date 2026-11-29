-- Roda uma vez, na primeira subida do PostgreSQL (volume vazio).
-- Banco "calango", separado do banco interno do Airflow, com uma tabela por entidade da FakeStore.

CREATE ROLE calango LOGIN PASSWORD 'calango';
CREATE DATABASE calango OWNER calango;

\connect calango
SET ROLE calango;

CREATE SCHEMA marketplace;

CREATE TABLE marketplace.users (
    id            INTEGER PRIMARY KEY,
    email         TEXT NOT NULL,
    username      TEXT NOT NULL,
    primeiro_nome TEXT,
    sobrenome     TEXT,
    cidade        TEXT,
    atualizado_em TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE marketplace.products (
    id            INTEGER PRIMARY KEY,
    titulo        TEXT NOT NULL,
    preco         NUMERIC(10, 2) NOT NULL,
    categoria     TEXT NOT NULL,
    nota          NUMERIC(3, 1),
    avaliacoes    INTEGER,
    atualizado_em TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Um registro por produto dentro de cada carrinho
CREATE TABLE marketplace.cart_items (
    cart_id       INTEGER NOT NULL,
    user_id       INTEGER NOT NULL,
    data_carrinho TIMESTAMPTZ NOT NULL,
    product_id    INTEGER NOT NULL,
    quantidade    INTEGER NOT NULL,
    atualizado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (cart_id, product_id)
);

-- Uma linha por captura: qual execução, qual entidade, quantos registros e qual worker rodou
CREATE TABLE marketplace.capturas (
    run_id       TEXT NOT NULL,
    endpoint     TEXT NOT NULL,
    registros    INTEGER NOT NULL,
    worker       TEXT NOT NULL,
    capturado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (run_id, endpoint)
);
