drop table cdm.user_product_counters ;

CREATE TABLE cdm.user_product_counters (
    id           SERIAL       PRIMARY KEY,
    user_id      UUID      NOT NULL,
    product_id   UUID         NOT NULL,
    product_name VARCHAR      NOT NULL,
    order_cnt    INTEGER      NOT NULL DEFAULT 0
                                CHECK (order_cnt >= 0)
);

create unique index idx_user_product_counters_user_product
	on cdm.user_product_counters (user_id, product_id);

DROP TABLE IF EXISTS cdm.user_category_counters;

CREATE TABLE cdm.user_category_counters (
    id             SERIAL       PRIMARY KEY,
    user_id        UUID         NOT NULL,
    category_id    UUID         NOT NULL,
    category_name  VARCHAR      NOT NULL,
    order_cnt      INTEGER      NOT NULL DEFAULT 0
                                  CHECK (order_cnt >= 0)
);

CREATE UNIQUE INDEX idx_user_category_counters_user_category
    ON cdm.user_category_counters (user_id, category_id);

DROP TABLE IF EXISTS stg.order_events;

CREATE TABLE stg.order_events (
    id           SERIAL      PRIMARY KEY,
    object_id    integer     NOT NULL UNIQUE,
    object_type  VARCHAR     NOT NULL,
    sent_dttm    TIMESTAMP   NOT NULL,
    payload      JSON        NOT NULL
);

DROP TABLE IF EXISTS dds.h_user;

CREATE TABLE dds.h_user (
    h_user_pk  UUID        PRIMARY KEY,
    user_id    VARCHAR     NOT NULL UNIQUE,
    load_dt    TIMESTAMP   NOT NULL,
    load_src   VARCHAR     NOT NULL
);

DROP TABLE IF EXISTS dds.h_product;

CREATE TABLE dds.h_product (
    h_product_pk  UUID        PRIMARY KEY,
    product_id    VARCHAR     NOT NULL UNIQUE,
    load_dt       TIMESTAMP   NOT NULL,
    load_src      VARCHAR     NOT NULL
);

DROP TABLE IF EXISTS dds.h_category;

CREATE TABLE dds.h_category (
    h_category_pk  UUID        PRIMARY KEY,
    category_name  VARCHAR     NOT NULL UNIQUE,
    load_dt        TIMESTAMP   NOT NULL,
    load_src       VARCHAR     NOT NULL
);

DROP TABLE IF EXISTS dds.h_restaurant;

CREATE TABLE dds.h_restaurant (
    h_restaurant_pk  UUID        PRIMARY KEY,
    restaurant_id    VARCHAR     NOT NULL UNIQUE,
    load_dt          TIMESTAMP   NOT NULL,
    load_src         VARCHAR     NOT NULL
);

DROP TABLE IF EXISTS dds.h_order;

CREATE TABLE dds.h_order (
    h_order_pk  UUID        PRIMARY KEY,
    order_id    INTEGER     NOT NULL UNIQUE,
    order_dt    TIMESTAMP   NOT NULL,
    load_dt     TIMESTAMP   NOT NULL,
    load_src    VARCHAR     NOT NULL
);

DROP TABLE IF EXISTS dds.l_order_product;

CREATE TABLE dds.l_order_product (
    hk_order_product_pk  UUID        PRIMARY KEY,
    h_order_pk           UUID        NOT NULL,
    h_product_pk         UUID        NOT NULL,
    load_dt              TIMESTAMP   NOT NULL,
    load_src             VARCHAR     NOT NULL,
    CONSTRAINT fk_order_fk   FOREIGN KEY (h_order_pk)   REFERENCES dds.h_order(h_order_pk),
    CONSTRAINT fk_product_fk FOREIGN KEY (h_product_pk) REFERENCES dds.h_product(h_product_pk)
);

DROP TABLE IF EXISTS dds.l_product_restaurant;

CREATE TABLE dds.l_product_restaurant (
    hk_product_restaurant_pk  UUID        PRIMARY KEY,
    h_product_pk              UUID        NOT NULL,
    h_restaurant_pk           UUID        NOT NULL,
    load_dt                   TIMESTAMP   NOT NULL,
    load_src                  VARCHAR     NOT NULL,  
    CONSTRAINT fk_product_fk    FOREIGN KEY (h_product_pk)    REFERENCES dds.h_product(h_product_pk),
    CONSTRAINT fk_restaurant_fk FOREIGN KEY (h_restaurant_pk) REFERENCES dds.h_restaurant(h_restaurant_pk)
);

DROP TABLE IF EXISTS dds.l_product_category;

CREATE TABLE dds.l_product_category (
    hk_product_category_pk UUID        PRIMARY KEY,
    h_product_pk           UUID        NOT NULL,
    h_category_pk          UUID        NOT NULL,
    load_dt                TIMESTAMP   NOT NULL,
    load_src               VARCHAR     NOT NULL,
    CONSTRAINT fk_product_fk  FOREIGN KEY (h_product_pk)  REFERENCES dds.h_product(h_product_pk),
    CONSTRAINT fk_category_fk FOREIGN KEY (h_category_pk) REFERENCES dds.h_category(h_category_pk)
);

DROP TABLE IF EXISTS dds.l_order_user;

CREATE TABLE dds.l_order_user (
    hk_order_user_pk UUID        PRIMARY KEY,
    h_order_pk       UUID        NOT NULL,
    h_user_pk        UUID        NOT NULL,
    load_dt          TIMESTAMP   NOT NULL,
    load_src         VARCHAR     NOT NULL,
    CONSTRAINT fk_order_fk FOREIGN KEY (h_order_pk) REFERENCES dds.h_order(h_order_pk),
    CONSTRAINT fk_user_fk  FOREIGN KEY (h_user_pk)  REFERENCES dds.h_user(h_user_pk)
);

DROP TABLE IF EXISTS dds.s_user_names;

CREATE TABLE dds.s_user_names (
    hk_user_names_hashdiff UUID        NOT NULL,
    h_user_pk              UUID        NOT NULL,
    username               VARCHAR     NOT NULL,
    userlogin              VARCHAR     NOT NULL,
    load_dt                TIMESTAMP   NOT NULL,
    load_src               VARCHAR     NOT NULL,
    CONSTRAINT pk_s_user_names PRIMARY KEY (h_user_pk, load_dt),
    CONSTRAINT fk_h_user_pk FOREIGN KEY (h_user_pk) REFERENCES dds.h_user(h_user_pk)
);

DROP TABLE IF EXISTS dds.s_product_names;

CREATE TABLE dds.s_product_names (
    hk_product_names_hashdiff UUID        NOT NULL,
    h_product_pk              UUID        NOT NULL,
    name                      VARCHAR     NOT NULL,
    load_dt                   TIMESTAMP   NOT NULL,
    load_src                  VARCHAR     NOT NULL,
    CONSTRAINT pk_s_product_names PRIMARY KEY (h_product_pk, load_dt),
    CONSTRAINT fk_h_product_pk FOREIGN KEY (h_product_pk) REFERENCES dds.h_product(h_product_pk)
);

DROP TABLE IF EXISTS dds.s_restaurant_names;

CREATE TABLE dds.s_restaurant_names (
    hk_restaurant_names_hashdiff UUID        NOT NULL,
    h_restaurant_pk              UUID        NOT NULL,
    name                         VARCHAR     NOT NULL,
    load_dt                      TIMESTAMP   NOT NULL,
    load_src                     VARCHAR     NOT NULL,
    CONSTRAINT pk_s_restaurant_names PRIMARY KEY (h_restaurant_pk, load_dt),
    CONSTRAINT fk_h_restaurant_pk FOREIGN KEY (h_restaurant_pk) REFERENCES dds.h_restaurant(h_restaurant_pk)
);

DROP TABLE IF EXISTS dds.s_order_cost;

CREATE TABLE dds.s_order_cost (
    hk_order_cost_hashdiff UUID         NOT NULL,
    h_order_pk             UUID         NOT NULL,
    cost                   DECIMAL(19, 5) NOT NULL CHECK (cost >= 0),
    payment                DECIMAL(19, 5) NOT NULL CHECK (payment >= 0),
    load_dt                TIMESTAMP    NOT NULL,
    load_src               VARCHAR      NOT NULL,
    CONSTRAINT pk_s_order_cost PRIMARY KEY (h_order_pk, load_dt),
    CONSTRAINT fk_h_order_pk FOREIGN KEY (h_order_pk) REFERENCES dds.h_order(h_order_pk)
);

DROP TABLE IF EXISTS dds.s_order_status;

CREATE TABLE dds.s_order_status (
    hk_order_status_hashdiff UUID        NOT NULL,
    h_order_pk               UUID        NOT NULL,
    status                   VARCHAR     NOT NULL,
    load_dt                  TIMESTAMP   NOT NULL,
    load_src                 VARCHAR     NOT NULL,
    CONSTRAINT pk_s_order_status PRIMARY KEY (h_order_pk, load_dt),
    CONSTRAINT fk_h_order_pk FOREIGN KEY (h_order_pk) REFERENCES dds.h_order(h_order_pk)
);