from dataclasses import dataclass
import os


@dataclass(frozen=True)
class Settings:
    database_url: str = ""
    public_url: str = "http://localhost:8000"
    app_link: str = "dancemusic://account"
    access_minutes: int = 15
    refresh_days: int = 30
    smtp_host: str = ""
    smtp_port: int = 1025
    smtp_user: str = ""
    smtp_password: str = ""
    mail_from: str = "DanceMusic <noreply@localhost>"
    smtp_tls: bool = False
    history_days: int = 30
    implicit_days: int = 90
    origins: tuple[str, ...] = ()

    def __post_init__(self):
        if not 1 <= self.history_days <= 30:
            raise ValueError('HISTORY_RETENTION_DAYS must be between 1 and 30, matching the published maximum')

    @classmethod
    def from_env(cls):
        return cls(
            database_url=os.getenv("DATABASE_URL", ""),
            public_url=os.getenv("PUBLIC_URL", "http://localhost:8000"),
            app_link=os.getenv("APP_LINK", "dancemusic://account"),
            access_minutes=int(os.getenv("ACCESS_MINUTES", "15")),
            refresh_days=int(os.getenv("REFRESH_DAYS", "30")),
            smtp_host=os.getenv("SMTP_HOST", ""), smtp_port=int(os.getenv("SMTP_PORT", "1025")),
            smtp_user=os.getenv("SMTP_USER", ""), smtp_password=os.getenv("SMTP_PASSWORD", ""),
            mail_from=os.getenv("MAIL_FROM", "DanceMusic <noreply@localhost>"),
            smtp_tls=os.getenv("SMTP_TLS", "false").lower() == "true",
            history_days=int(os.getenv("HISTORY_RETENTION_DAYS", "30")),
            implicit_days=int(os.getenv("IMPLICIT_WINDOW_DAYS", "90")),
            origins=tuple(x.strip() for x in os.getenv("CORS_ALLOW_ORIGINS", "").split(",") if x.strip() and x.strip() != "*"),
        )
