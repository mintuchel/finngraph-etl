from __future__ import annotations

from functools import lru_cache
from pathlib import Path
from typing import Annotated

from pydantic import Field, SecretStr, ValidationError, field_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict

from pipelines.common.failures import ConfigError

ENV_FILE = Path(__file__).resolve().parents[2] / ".env"

CHAT_MODEL_ROLES = ("cluster_title", "summary", "triples")
CHAT_PROVIDERS = ("gemini", "openai")

Weights = Annotated[tuple[float, ...], NoDecode]


class Settings(BaseSettings):
    """모든 도메인이 읽는 설정. 루트 .env 를 읽고 환경변수가 우선한다. 필드는 .env.example 의 순서를
    따른다. 코드에는 기본값이 없다 — 모든 키가 .env(또는 환경변수)에 있어야 하고, 하나라도 빠지면
    get_settings() 가 시작 시점에 실패한다. 자격 증명(네이버·Gemini)은 값이 비어 있으면 그 task 가
    시작 시 실패한다 — news.extractors.search_collector.validate_search_settings."""

    model_config = SettingsConfigDict(env_file=ENV_FILE, env_file_encoding="utf-8", extra="ignore")

    log_level: str = Field(validation_alias="LOG_LEVEL")

    naver_client_id: SecretStr = Field(validation_alias="NAVER_CLIENT_ID")
    naver_client_secret: SecretStr = Field(validation_alias="NAVER_CLIENT_SECRET")

    krx_id: str = Field(validation_alias="KRX_ID")
    krx_pw: str = Field(validation_alias="KRX_PW")

    dart_api_key: str = Field(validation_alias="DART_API_KEY")

    database_url: str = Field(
        validation_alias="DATABASE_URL",
    )

    neo4j_uri: str = Field(validation_alias="NEO4J_URI")
    neo4j_user: str = Field(validation_alias="NEO4J_USER")
    neo4j_password: SecretStr = Field(validation_alias="NEO4J_PASSWORD")

    openai_api_key: SecretStr = Field(validation_alias="OPENAI_API_KEY")
    openai_cluster_title_model: str = Field(validation_alias="OPENAI_CLUSTER_TITLE_MODEL")
    openai_summary_model: str = Field(validation_alias="OPENAI_SUMMARY_MODEL")
    openai_triples_model: str = Field(validation_alias="OPENAI_TRIPLES_MODEL")
    openai_request_timeout: int = Field(validation_alias="OPENAI_REQUEST_TIMEOUT")
    openai_reasoning_effort: str = Field(validation_alias="OPENAI_REASONING_EFFORT")

    google_api_key: SecretStr = Field(validation_alias="GOOGLE_API_KEY")
    gemini_chat_model: str = Field(validation_alias="GEMINI_CHAT_MODEL")
    gemini_cluster_title_model: str = Field(validation_alias="GEMINI_CLUSTER_TITLE_MODEL")
    gemini_summary_model: str = Field(validation_alias="GEMINI_SUMMARY_MODEL")
    gemini_triples_model: str = Field(validation_alias="GEMINI_TRIPLES_MODEL")
    gemini_request_timeout: int = Field(validation_alias="GEMINI_REQUEST_TIMEOUT")

    theme_hot_count: int = Field(validation_alias="THEME_HOT_COUNT")

    search_max_pages: int = Field(validation_alias="NEWS_SEARCH_MAX_PAGES")
    collect_chunk_size: int = Field(validation_alias="NEWS_COLLECT_CHUNK_SIZE")
    article_chunk_size: int = Field(ge=1, validation_alias="NEWS_ARTICLE_CHUNK_SIZE")

    body_fetch_workers: int = Field(validation_alias="NEWS_BODY_FETCH_WORKERS")
    title_duplicate_days: int = Field(ge=0, validation_alias="NEWS_TITLE_DUPLICATE_DAYS")
    title_duplicate_min: float = Field(gt=0, le=1, validation_alias="NEWS_TITLE_DUPLICATE_MIN")

    llm_body_limit: int = Field(validation_alias="NEWS_LLM_BODY_LIMIT")
    llm_max_concurrency: int = Field(validation_alias="NEWS_LLM_MAX_CONCURRENCY")
    llm_max_tokens: int = Field(validation_alias="NEWS_LLM_MAX_TOKENS")

    cluster_threshold: float = Field(validation_alias="NEWS_CLUSTER_THRESHOLD")
    cluster_text_weights: Weights = Field(validation_alias="NEWS_CLUSTER_TEXT_WEIGHTS")
    cluster_time_weights: Weights = Field(validation_alias="NEWS_CLUSTER_TIME_WEIGHTS")
    cluster_time_sigma_hours: float = Field(validation_alias="NEWS_CLUSTER_TIME_SIGMA_HOURS")
    cluster_candidate_days: int = Field(validation_alias="NEWS_CLUSTER_CANDIDATE_DAYS")
    cluster_max_span_days: int = Field(validation_alias="NEWS_CLUSTER_MAX_SPAN_DAYS")
    cluster_idf_days: int = Field(validation_alias="NEWS_CLUSTER_IDF_DAYS")
    cluster_promote_size: int = Field(validation_alias="NEWS_CLUSTER_PROMOTE_SIZE")
    cluster_promote_retry_days: int = Field(validation_alias="NEWS_CLUSTER_PROMOTE_RETRY_DAYS")
    cluster_representative_min_chars: int = Field(
        validation_alias="NEWS_CLUSTER_REPRESENTATIVE_MIN_CHARS"
    )
    cluster_keyword_count: int = Field(validation_alias="NEWS_CLUSTER_KEYWORD_COUNT")
    cluster_title_max_chars: int = Field(validation_alias="NEWS_CLUSTER_TITLE_MAX_CHARS")
    cluster_title_headlines: int = Field(validation_alias="NEWS_CLUSTER_TITLE_HEADLINES")

    relevance_company_min: float = Field(ge=0, le=1, validation_alias="NEWS_RELEVANCE_COMPANY_MIN")
    relevance_gate_min: float = Field(ge=0, le=1, validation_alias="NEWS_RELEVANCE_GATE_MIN")
    entity_company_min: float = Field(ge=0, le=1, validation_alias="NEWS_ENTITY_COMPANY_MIN")

    jev_api_key: str = Field(validation_alias="JEV_API_KEY")
    jev_model: str = Field(validation_alias="JEV_MODEL")
    jev_request_timeout: int = Field(validation_alias="JEV_REQUEST_TIMEOUT")

    @field_validator("cluster_text_weights", "cluster_time_weights", mode="before")
    @classmethod
    def _split_weights(cls, value):
        if isinstance(value, str):
            return tuple(float(part) for part in value.split(",") if part.strip())
        return value

    @field_validator("cluster_text_weights")
    @classmethod
    def _four_text_weights(cls, value: tuple[float, ...]) -> tuple[float, ...]:
        if len(value) != 4:
            raise ValueError("NEWS_CLUSTER_TEXT_WEIGHTS 는 title,body,all,entities 4개여야 한다")
        return value

    @field_validator("cluster_time_weights")
    @classmethod
    def _three_time_weights(cls, value: tuple[float, ...]) -> tuple[float, ...]:
        if len(value) != 3:
            raise ValueError("NEWS_CLUSTER_TIME_WEIGHTS 는 last,mean,first 3개여야 한다")
        return value

    def chat_provider(self, role: str) -> str:
        """역할(CHAT_MODEL_ROLES)의 벤더(CHAT_PROVIDERS).
        OPENAI_<ROLE>_MODEL 이 있으면 openai, 없으면 gemini."""
        if role not in CHAT_MODEL_ROLES:
            raise ValueError(f"알 수 없는 모델 역할: {role}")
        return "openai" if getattr(self, f"openai_{role}_model") else "gemini"

    def chat_model(self, role: str) -> str:
        """역할(CHAT_MODEL_ROLES)에 쓸 모델 ID. openai 역할은 OPENAI_<ROLE>_MODEL, gemini 역할은
        GEMINI_<ROLE>_MODEL(비면 GEMINI_CHAT_MODEL)."""
        if self.chat_provider(role) == "openai":
            return getattr(self, f"openai_{role}_model")
        model = getattr(self, f"gemini_{role}_model") or self.gemini_chat_model
        if not model:
            raise ConfigError(f"GEMINI_CHAT_MODEL 또는 GEMINI_{role.upper()}_MODEL 이 비어 있다")
        return model


@lru_cache
def get_settings() -> Settings:
    """설정 싱글턴. 키가 빠졌거나 값이 잘못되면 어떤 키인지 적어 ConfigError 로 실패한다."""
    try:
        return Settings()
    except ValidationError as exc:
        problems = ", ".join(
            f"{'.'.join(str(part) for part in err['loc'])}({err['msg']})" for err in exc.errors()
        )
        raise ConfigError(
            f"설정이 비어 있거나 잘못됐다 — .env 를 .env.example 대로 채운다: {problems}"
        ) from exc
