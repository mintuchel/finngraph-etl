DO $$
BEGIN
  EXECUTE format('ALTER DATABASE %I SET timezone TO ''Asia/Seoul''', current_database());
END $$;

CREATE TABLE IF NOT EXISTS stocks (
  id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  name       text NOT NULL,
  ticker     varchar(20) NOT NULL,
  isin       varchar(12) UNIQUE,
  exchange   varchar(16) NOT NULL,
  market_cap               bigint,
  listed_shares            bigint,
  change_rate              numeric(12, 4),
  per                      numeric(12, 4),
  eps                      numeric(18, 4),
  pbr                      numeric(12, 4),
  bps                      numeric(18, 4),
  roe                      numeric(12, 4),
  dps                      numeric(18, 4),
  div                      numeric(12, 4),
  change_rate_1w           numeric(12, 4),
  change_rate_1m           numeric(12, 4),
  change_rate_3m           numeric(12, 4),
  change_rate_base_date    date,
  week52_high              numeric(18, 4),
  week52_low               numeric(18, 4),
  is_krx100    boolean NOT NULL DEFAULT false,
  is_krx300    boolean NOT NULL DEFAULT false,
  is_kosdaq150 boolean NOT NULL DEFAULT false,
  created_at date NOT NULL DEFAULT CURRENT_DATE,
  UNIQUE (ticker)
);
COMMENT ON TABLE stocks IS '종목';

CREATE TABLE IF NOT EXISTS stock_aliases (
  id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  stock_id   bigint NOT NULL REFERENCES stocks(id) ON DELETE CASCADE,
  alias      text NOT NULL,
  alias_type varchar(16) NOT NULL,
  created_at date NOT NULL DEFAULT CURRENT_DATE,
  CONSTRAINT ck_stock_aliases_type CHECK (alias_type IN ('ABBR', 'SLANG', 'OFFICIAL', 'VARIANT')),
  UNIQUE (stock_id, alias)
);
COMMENT ON TABLE stock_aliases IS '종목 별칭 사전';
CREATE UNIQUE INDEX IF NOT EXISTS ux_stock_aliases_alias ON stock_aliases (alias);

CREATE TABLE IF NOT EXISTS stock_valuations (
  id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  stock_id     bigint NOT NULL REFERENCES stocks(id) ON DELETE CASCADE,
  fiscal_year  smallint NOT NULL,
  per          numeric(12, 4),
  pbr          numeric(12, 4),
  roe          numeric(12, 4),
  eps          numeric(18, 4),
  bps          numeric(18, 4),
  div          numeric(12, 4),
  dps          numeric(18, 4),
  payout_ratio numeric(12, 4),
  created_at   date NOT NULL DEFAULT CURRENT_DATE,
  UNIQUE (stock_id, fiscal_year)
);
COMMENT ON TABLE stock_valuations IS '투자지표 (연도별, 해당 연도 마지막 거래일 스냅샷)';

CREATE TABLE IF NOT EXISTS stock_candles_daily (
  id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  stock_id    bigint NOT NULL REFERENCES stocks(id) ON DELETE CASCADE,
  trade_date  date NOT NULL,
  open        numeric(18, 4),
  high        numeric(18, 4),
  low         numeric(18, 4),
  close       numeric(18, 4),
  trade_volume bigint,
  trade_value bigint,
  created_at  date NOT NULL DEFAULT CURRENT_DATE,
  UNIQUE (stock_id, trade_date)
);
COMMENT ON TABLE stock_candles_daily IS '종목 일봉';

CREATE TABLE IF NOT EXISTS stock_candles_period (
  id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  stock_id    bigint NOT NULL REFERENCES stocks(id) ON DELETE CASCADE,
  period      varchar(1) NOT NULL CHECK (period IN ('W', 'M')),
  base_date   date NOT NULL,
  open        numeric(18, 4),
  high        numeric(18, 4),
  low         numeric(18, 4),
  close       numeric(18, 4),
  trade_volume bigint,
  trade_value bigint,
  created_at  date NOT NULL DEFAULT CURRENT_DATE,
  UNIQUE (stock_id, period, base_date)
);
COMMENT ON TABLE stock_candles_period IS '종목 기간봉 (주/월)';

CREATE TABLE IF NOT EXISTS stock_investor_flows (
  id                  bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  stock_id            bigint NOT NULL REFERENCES stocks(id) ON DELETE CASCADE,
  trade_date          date NOT NULL,
  individual_net_qty  bigint,
  institution_net_qty bigint,
  foreign_net_qty     bigint,
  foreign_hold_ratio  numeric(12, 4),
  created_at          date NOT NULL DEFAULT CURRENT_DATE,
  UNIQUE (stock_id, trade_date)
);
COMMENT ON TABLE stock_investor_flows IS '투자자별 수급 (순매수 수량)';

CREATE TABLE IF NOT EXISTS companies (
  id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  stock_id    bigint UNIQUE REFERENCES stocks(id) ON DELETE SET NULL,
  name        text NOT NULL,
  corp_code   varchar(8) UNIQUE,
  description text,
  country     varchar(2),
  image_url   text,
  created_at  date NOT NULL DEFAULT CURRENT_DATE
);
COMMENT ON TABLE companies IS '회사';

CREATE TABLE IF NOT EXISTS company_fundamentals (
  id                      bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  company_id              bigint NOT NULL REFERENCES companies(id) ON DELETE CASCADE,
  fiscal_year             smallint NOT NULL,
  sales                   numeric(20, 0),
  operating_profit        numeric(20, 0),
  operating_profit_margin numeric(12, 4),
  net_profit_margin       numeric(12, 4),
  total_assets            numeric(20, 0),
  total_equity            numeric(20, 0),
  total_liabilities       numeric(20, 0),
  debt_ratio              numeric(12, 4),
  is_consensus            boolean NOT NULL DEFAULT false,
  created_at              date NOT NULL DEFAULT CURRENT_DATE,
  UNIQUE (company_id, fiscal_year)
);
COMMENT ON TABLE company_fundamentals IS '재무지표 (연간, 컨센서스 포함)';

CREATE TABLE IF NOT EXISTS themes (
  id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  name        text NOT NULL,
  description text,
  sources     text[] NOT NULL DEFAULT '{}',
  change_rate_1w           numeric(12, 4),
  change_rate_1m           numeric(12, 4),
  change_rate_3m           numeric(12, 4),
  change_rate_base_date    date,
  created_at  date NOT NULL DEFAULT CURRENT_DATE,
  UNIQUE (name)
);
COMMENT ON TABLE themes IS '테마';

CREATE TABLE IF NOT EXISTS theme_stocks (
  id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  theme_id   bigint NOT NULL REFERENCES themes(id) ON DELETE CASCADE,
  stock_id   bigint NOT NULL REFERENCES stocks(id) ON DELETE CASCADE,
  reason     text,
  created_at date NOT NULL DEFAULT CURRENT_DATE,
  UNIQUE (theme_id, stock_id)
);
COMMENT ON TABLE theme_stocks IS '테마 편입 종목';
CREATE INDEX IF NOT EXISTS ix_theme_stocks_stock_id ON theme_stocks (stock_id);

CREATE TABLE IF NOT EXISTS theme_candles_daily (
  id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  theme_id    bigint NOT NULL REFERENCES themes(id) ON DELETE CASCADE,
  trade_date  date NOT NULL,
  open        numeric(18, 4),
  high        numeric(18, 4),
  low         numeric(18, 4),
  close       numeric(18, 4),
  trade_volume bigint,
  trade_value bigint,
  change_rate numeric(12, 4),
  created_at  date NOT NULL DEFAULT CURRENT_DATE,
  UNIQUE (theme_id, trade_date)
);
COMMENT ON TABLE theme_candles_daily IS '테마 일봉 (시총 가중·종목당 25% 상한 체인 지수, 기준 1000)';

CREATE TABLE IF NOT EXISTS theme_candles_period (
  id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  theme_id    bigint NOT NULL REFERENCES themes(id) ON DELETE CASCADE,
  period      varchar(1) NOT NULL CHECK (period IN ('W', 'M')),
  base_date   date NOT NULL,
  open        numeric(18, 4),
  high        numeric(18, 4),
  low         numeric(18, 4),
  close       numeric(18, 4),
  trade_volume bigint,
  trade_value bigint,
  change_rate numeric(12, 4),
  created_at  date NOT NULL DEFAULT CURRENT_DATE,
  UNIQUE (theme_id, period, base_date)
);
COMMENT ON TABLE theme_candles_period IS '테마 기간봉 (주/월)';

CREATE TABLE IF NOT EXISTS hot_themes (
  id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  trade_date  date NOT NULL,
  theme_id    bigint NOT NULL REFERENCES themes(id) ON DELETE CASCADE,
  created_at  timestamptz NOT NULL DEFAULT now(),
  UNIQUE (trade_date, theme_id)
);
COMMENT ON TABLE hot_themes IS '거래일별 핫테마 집합';

CREATE TABLE IF NOT EXISTS news_clusters (
  id                 bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  representative_id  bigint,
  title              text,
  keywords           text[] NOT NULL DEFAULT '{}',
  centroids          jsonb NOT NULL DEFAULT '{}'::jsonb,
  article_count          integer NOT NULL DEFAULT 0,
  first_published_at timestamptz NOT NULL,
  mean_published_at  timestamptz NOT NULL,
  last_published_at  timestamptz NOT NULL,
  created_at         timestamptz NOT NULL DEFAULT now(),
  updated_at         timestamptz NOT NULL DEFAULT now()
);
COMMENT ON TABLE news_clusters IS '뉴스 클러스터';
CREATE INDEX IF NOT EXISTS ix_news_clusters_last_published_at ON news_clusters (last_published_at);

CREATE TABLE IF NOT EXISTS news (
  id                 bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  title              text NOT NULL,
  body               text NOT NULL,
  summary            jsonb,
  link               text NOT NULL,
  original_link      text,
  cluster_id         bigint REFERENCES news_clusters(id) ON DELETE SET NULL,
  term_weights       jsonb,
  cluster_score numeric(12, 6),
  cluster_features   jsonb,
  triple_extracted   boolean,
  published_at       timestamptz NOT NULL,
  collected_at       timestamptz NOT NULL DEFAULT now(),
  link_hash          uuid GENERATED ALWAYS AS (md5(link)::uuid) STORED NOT NULL
);
COMMENT ON TABLE news IS '뉴스';
CREATE UNIQUE INDEX IF NOT EXISTS ux_news_link_hash ON news (link_hash);
CREATE INDEX IF NOT EXISTS ix_news_cluster_id ON news (cluster_id);
CREATE INDEX IF NOT EXISTS ix_news_published_at ON news (published_at DESC);
CREATE INDEX IF NOT EXISTS ix_news_unvectorized ON news (id) WHERE term_weights IS NULL;
CREATE INDEX IF NOT EXISTS ix_news_unclustered ON news (id) WHERE cluster_id IS NULL;

DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'fk_news_clusters_representative') THEN
    ALTER TABLE news_clusters
      ADD CONSTRAINT fk_news_clusters_representative
      FOREIGN KEY (representative_id) REFERENCES news(id) ON DELETE SET NULL;
  END IF;
END $$;

CREATE TABLE IF NOT EXISTS news_cluster_idf_terms (
  field text    NOT NULL,
  token text    NOT NULL,
  df    integer NOT NULL,
  PRIMARY KEY (field, token)
);
COMMENT ON TABLE news_cluster_idf_terms IS '뉴스 클러스터링 IDF 사전 (서브벡터별 토큰 문서 수)';

CREATE TABLE IF NOT EXISTS news_cluster_idf_meta (
  id             smallint    PRIMARY KEY DEFAULT 1 CHECK (id = 1),
  article_count integer     NOT NULL,
  corpus_since   timestamptz NOT NULL,
  built_at       timestamptz NOT NULL
);
COMMENT ON TABLE news_cluster_idf_meta IS '뉴스 클러스터링 IDF 사전 메타 (문서 수·집계 시각)';

CREATE TABLE IF NOT EXISTS news_stocks (
  id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  news_id    bigint NOT NULL REFERENCES news(id) ON DELETE CASCADE,
  stock_id   bigint NOT NULL REFERENCES stocks(id) ON DELETE CASCADE,
  type       varchar(10) NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT ck_news_stocks_type CHECK (type IN ('deal', 'risk', 'benefit')),
  UNIQUE (news_id, stock_id)
);
COMMENT ON TABLE news_stocks IS '뉴스 관련 종목 (관련성 필터를 통과한 제목 종목 + 통과 유형)';
COMMENT ON COLUMN news_stocks.type IS '관련성 통과 유형: deal · risk · benefit';
CREATE INDEX IF NOT EXISTS ix_news_stocks_stock_id ON news_stocks (stock_id);

CREATE TABLE IF NOT EXISTS news_candidates (
  id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  link          text NOT NULL,
  original_link text,
  title         text NOT NULL,
  published_at  timestamptz NOT NULL,
  title_stocks  jsonb NOT NULL DEFAULT '[]',
  title_tokens  text[],
  collected_at  timestamptz NOT NULL DEFAULT now(),
  judged_at     timestamptz,
  relevance     jsonb,
  crawled_at    timestamptz,
  rejected_by   text CHECK (rejected_by IN
                  ('similar_title', 'relevance', 'judge_failed', 'no_body', 'save_failed')),
  link_hash          uuid GENERATED ALWAYS AS (md5(link)::uuid) STORED NOT NULL,
  original_link_hash uuid GENERATED ALWAYS AS (md5(original_link)::uuid) STORED
);
COMMENT ON TABLE news_candidates IS '수집 후보 기사 장부 (기사별 수집·판정·본문 단계와 탈락 사유)';
COMMENT ON COLUMN news_candidates.link_hash IS 'link 의 MD5. 수집 때 배제 기준';
COMMENT ON COLUMN news_candidates.original_link_hash IS 'original_link 의 MD5. link_hash 와 함께 배제 기준';
CREATE UNIQUE INDEX IF NOT EXISTS ux_news_candidates_link_hash ON news_candidates (link_hash);
CREATE INDEX IF NOT EXISTS ix_news_candidates_original_link_hash
  ON news_candidates (original_link_hash);
CREATE INDEX IF NOT EXISTS ix_news_candidates_published_at ON news_candidates (published_at);
CREATE INDEX IF NOT EXISTS ix_news_candidates_unfinished
  ON news_candidates (id) WHERE rejected_by IS NULL AND crawled_at IS NULL;

CREATE TABLE IF NOT EXISTS search_queries (
  id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  keyword    text NOT NULL,
  is_active  boolean NOT NULL DEFAULT true,
  created_at date NOT NULL DEFAULT CURRENT_DATE,
  CONSTRAINT ck_search_queries_keyword_trimmed CHECK (keyword = BTRIM(keyword) AND keyword <> ''),
  CONSTRAINT ck_search_queries_keyword_no_placeholder CHECK (keyword NOT LIKE '%{%'),
  UNIQUE (keyword)
);
COMMENT ON TABLE search_queries IS '뉴스 검색 키워드 (검색어 = 종목명,키워드)';

INSERT INTO search_queries (keyword) VALUES
  ('공급'), ('계약'), ('수혜'), ('호재'), ('악재'), ('특징주')
ON CONFLICT (keyword) DO NOTHING;

CREATE TABLE IF NOT EXISTS news_triples (
  id               bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  cluster_id       bigint NOT NULL REFERENCES news_clusters(id) ON DELETE CASCADE,
  news_id          bigint NOT NULL REFERENCES news(id) ON DELETE CASCADE,
  subject_stock_id bigint NOT NULL REFERENCES stocks(id) ON DELETE CASCADE,
  relation         varchar(30) NOT NULL,
  object_stock_id  bigint NOT NULL REFERENCES stocks(id) ON DELETE CASCADE,
  item             text,
  tense            varchar(32) NOT NULL,
  evidence         text NOT NULL,
  mentioned_at     date NOT NULL,
  synced_at        timestamptz,
  created_at       timestamptz NOT NULL DEFAULT now(),
  source_sentence  text,
  CONSTRAINT ck_news_triples_irreflexive CHECK (subject_stock_id <> object_stock_id),
  CONSTRAINT ck_news_triples_relation
    CHECK (relation IN ('OWNS_STAKE_IN', 'ACQUIRES', 'SUPPLIES_TO', 'COMPETES_WITH', 'PARTNERS_WITH')),
  CONSTRAINT ck_news_triples_symmetric_order
    CHECK (relation NOT IN ('COMPETES_WITH', 'PARTNERS_WITH') OR subject_stock_id < object_stock_id),
  CONSTRAINT ck_news_triples_tense
    CHECK (tense IN ('past_or_present_fact', 'future_or_planned', 'modal_possibility')),
  CONSTRAINT uq_news_triples UNIQUE (cluster_id, subject_stock_id, relation, object_stock_id)
);
COMMENT ON TABLE news_triples IS '뉴스 삼중항 원장 (Neo4j 동기화 원천)';
COMMENT ON COLUMN news_triples.synced_at IS 'Neo4j 반영 시각. NULL = 미동기화';
COMMENT ON COLUMN news_triples.source_sentence IS
  '근거가 된 원문 문장(기사 본문 그대로). evidence 는 이를 맥락 복원해 다시 쓴 문장이다';
CREATE INDEX IF NOT EXISTS ix_news_triples_subject_stock_id ON news_triples (subject_stock_id);
CREATE INDEX IF NOT EXISTS ix_news_triples_object_stock_id ON news_triples (object_stock_id);
CREATE INDEX IF NOT EXISTS ix_news_triples_unsynced ON news_triples (id) WHERE synced_at IS NULL;

CREATE TABLE IF NOT EXISTS news_triple_stages (
  news_id    bigint PRIMARY KEY REFERENCES news(id) ON DELETE CASCADE,
  entities   jsonb NOT NULL,
  candidates jsonb,
  created_at timestamptz NOT NULL DEFAULT now()
);
COMMENT ON TABLE news_triple_stages IS '뉴스 삼중항 추출의 단계별 중간 결과 (처리가 끝나면 삭제)';
COMMENT ON COLUMN news_triple_stages.candidates IS '1단 후보 삼중항. NULL = 후보 추출 전';

CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE IF NOT EXISTS researches (
  id                  bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  nid                 bigint NOT NULL UNIQUE,
  stock_id            bigint NOT NULL REFERENCES stocks(id) ON DELETE CASCADE,
  broker_code         varchar(8) NOT NULL,
  broker_name         text NOT NULL,
  title               text NOT NULL,
  content             text NOT NULL,
  body                text,
  opinion_type        varchar(16),
  opinion_text        text,
  goal_price          numeric(18, 2),
  prev_goal_price     numeric(18, 2),
  price_at_write_date numeric(18, 2),
  read_count          integer,
  attach_url          text,
  attach_name         text,
  write_date          date NOT NULL,
  collected_at        timestamptz NOT NULL DEFAULT now()
);
COMMENT ON TABLE researches IS '종목 리서치 (네이버 증권)';
CREATE INDEX IF NOT EXISTS idx_researches_stock_write ON researches (stock_id, write_date DESC);
