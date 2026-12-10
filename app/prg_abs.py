from abc import ABC, abstractmethod
import pandas as pd
import re

class BaseScraper(ABC):
    """
    Minimal abstract base class.
    Mirrors the existing scraper structure exactly.
    """

    def __init__(self, config: dict):
        self.config = config

    # -------------------------
    # REQUIRED CORE STEPS
    # -------------------------

    # @abstractmethod
    def normalize_name(self, text: str) -> str:
        text = "" if text is None else str(text)

        text = re.sub(r"\b(limted|limlited|limited|ltd)\.?\b", "ltd", text, flags=re.I)
        text = re.sub(r"\b(private|pvt)\.?\b", "pvt", text, flags=re.I)
        text = re.sub(r"\bco\.?\b", "co", text, flags=re.I)

        text = text.replace("&amp;amp;", "&amp;").replace("&amp;amp;amp;", "&amp;")
        text = re.sub(r"\band\b", "&amp;", text, flags=re.I)

        text = re.sub(r"\s+", " ", text).strip()
        return text.lower()
        # pass

    @abstractmethod
    def get_payload(self, *args, **kwargs) -> dict:
        pass

    # @abstractmethod
    # def get_captcha(self) -> str:
    #     pass
    
    @abstractmethod
    def get_token(self) -> str:
        pass

    @abstractmethod
    def fetch_pages(self, payload: dict) -> list:
        pass

    @abstractmethod
    def extract_rows(self, soup) -> list:
        pass

    @abstractmethod
    def get_data(self, retries: int = 5) -> pd.DataFrame:
        """
        This remains the orchestration method.
        Base class does NOT implement it.
        """
        pass

    # -------------------------
    # OPTIONAL EXTENSIONS
    # -------------------------

    def filter_data(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Optional post-processing hook.
        Default: no filtering.
        """
        return df