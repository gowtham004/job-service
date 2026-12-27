
from dotenv import load_dotenv
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

load_dotenv()
class Settings(BaseSettings):
    database_url: str = "postgresql+pg8000://appuser:apppassword@localhost:5433/jobservice"
    redis_url: str = "redis://localhost:6379/0"
    llm_api_url: str = "http://host.docker.internal:11434/api/generate"
    llm_model: str = "phi3"
    llm_timeout_seconds: float = Field(default=30.0, gt=0)
    api_key: str = Field(default="dev-local-key", min_length=1)
    rate_limit_requests: int = Field(default=30, gt=0)
    rate_limit_window_seconds: int = Field(default=60, gt=0)


    # database_url = os.getenv("database_url")
    # redis_url = os.getenv("redis_url")
    # llm_api_url = os.getenv("llm_api_url")
    # llm_model = os.getenv("llm_model")
    # llm_timeout_seconds = os.getenv("llm_timeout_seconds")

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )


settings = Settings()