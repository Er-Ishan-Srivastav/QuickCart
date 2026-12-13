from pydantic_settings import BaseSettings, SettingsConfigDict

class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")
    app_env: str = "development"
    app_host: str = "0.0.0.0"
    app_port: int = 8000
    redis_url: str = "redis://localhost:6379/0"
    kafka_bootstrap_servers: str = "localhost:9092"
    dataset_dir: str = "./data/raw/quickcart_freshretailnet_reference_dataset"
    data_lake_dir: str = "./data/lake"
    model_dir: str = "./artifacts/models"
    simulator_api_url: str = "http://localhost:8000"
    simulator_rate_per_sec: int = 10
    simulator_seed: int = 20261212
    saarthi_beacon_key: str = ""

    @property
    def kafka_servers(self) -> list[str]:
        return [x.strip() for x in self.kafka_bootstrap_servers.split(",") if x.strip()]

settings = Settings()
