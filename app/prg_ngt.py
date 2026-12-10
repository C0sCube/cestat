import re
import time
import os
import requests
import pandas as pd
import urllib3
from bs4 import BeautifulSoup

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

from app.logger import get_global_logger
from app.utils import Helper
from app.prg_captcha import CaptchaSolver
from app.konstant import ROOT_DIR
from app.prg_abs import BaseScraper  


class NGT(BaseScraper):
    """
    National Green Tribunal scraper.
    Concrete implementation of BaseScraper.
    """

    def __init__(self, config: dict):
        super().__init__(config)

        self.session = requests.Session()
        self.logger = get_global_logger()
        self.utils = Helper()

        self.base_site = self.config["base_url"]
        self.data_site = self.config["data_url"]
        self.captcha_url = self.config["captcha_url"]
        self.selectors = self.config["selectors"]
        self.headers = self.config["headers"]
        self.empty_condition = self.config["empty_condition"]

        self.board = "NGT"

        self.model_path = os.path.join(ROOT_DIR, "docs", "captcha_model.pth")
        self.solver = CaptchaSolver(self.model_path)

    # ------------------------------------------------------------------
    # REQUIRED METHODS (from BaseScraper)
    # ------------------------------------------------------------------

    def get_payload(self, payload, captcha, zone_type, order_by, date_format):
        from_dt, to_dt = self.utils.generate_dates(date_format, minus_days=1)

        # hard-coded for now (your original code)
        # from_dt = "13/04/2026"
        # to_dt = "14/04/2026"

        payload.update({
            "zone_type": str(zone_type),
            "from_date": from_dt,
            "to_date": to_dt,
            "order_by": str(order_by),
            "captcha_input": captcha
        })

        print(payload)
        return payload

    def get_token(self) -> str:
        resp = self.session.get(self.captcha_url,headers=self.headers,verify=False)
        resp.raise_for_status()

        with open("captcha.png", "wb") as f:
            f.write(resp.content)

        time.sleep(1)
        # self.logger.info("Captcha saved as captcha.png")
        # return input("Enter captcha: ")
        
        prediction = self.solver.predict("captcha.png")
        print(f"Predict: {prediction}")
        return prediction

    def extract_rows(self, soup: BeautifulSoup) -> list:
        table = soup.find("table")

        if not table:
            self.logger.warning("No table found")
            return []

        rows = table.find_all("tr")
        if len(rows) < 2:
            return []

        if self.empty_condition in rows[1].get_text(strip=True).lower():
            self.logger.warning("Nothing Fetched Today. Empty Data")
            return []

        results = []

        for row in rows[1:]:
            cols = row.find_all("td")
            if not cols:
                continue

            row_data = [c.get_text(strip=True) for c in cols]

            link = None
            link_tag = row.find("a")

            if link_tag and link_tag.get("href"):
                link = link_tag["href"]
                if not link.startswith("http"):
                    link = self.base_site + link

            # print(link)
            row_data.append(link)
            results.append(row_data)

        return results

    def get_total_pages(self, soup: BeautifulSoup) -> int:
        pages = []

        pagination = self.selectors.get("pagination", "ul a")
        for a in soup.select(pagination):
            href = a.get("href")
            if not href:
                continue

            match = re.search(r"page=(\d+)", href)
            if match:
                pages.append(int(match.group(1)))

        return max(pages) if pages else 1

    def fetch_pages(self, payload: dict) -> list:
        all_results = []

        resp = self.session.post(
            self.data_site,
            data=payload,
            headers=self.headers,
            verify=False
        )
        resp.raise_for_status()

        if "Invalid Captcha" in resp.text:
            raise RuntimeError("Captcha failed")

        soup = BeautifulSoup(resp.text, "html.parser")
        page_results = self.extract_rows(soup)
        all_results.extend(page_results)

        self.logger.info(f"Page 1 → {len(page_results)} rows")

        total_pages = self.get_total_pages(soup)
        self.logger.info(f"Total pages: {total_pages}")

        params = payload.copy()
        params.pop("captcha_input", None)

        for page in range(2, total_pages + 1):
            self.logger.info(f"Fetching page {page}")

            params["page"] = page

            resp = self.session.get(self.data_site,params=params,headers=self.headers,verify=False)
            resp.raise_for_status()

            soup = BeautifulSoup(resp.text, "html.parser")
            page_results = self.extract_rows(soup)
            all_results.extend(page_results)

            self.logger.info(f"Page {page} → {len(page_results)} rows")

        return all_results

    # ------------------------------------------------------------------
    # ORCHESTRATOR (UNCHANGED LOGIC)
    # ------------------------------------------------------------------

    def get_data(self, retries: int = 10) -> pd.DataFrame:
        benches = self.config["benches"]
        order_types = self.config["order_type"]
        base_payload = self.config["api_payload"]
        date_format = self.config.get("date_format", "%d/%m/%Y")
        columns = self.config["columns"]

        for attempt in range(1, retries + 1):
            try:
                self.logger.info(f"NGT get_data attempt {attempt}/{retries}")
                all_results = []

                captcha = self.get_token()

                for order_name, order in order_types.items():
                    for bench_name, bench in benches.items():

                        payload = self.get_payload(base_payload.copy(),captcha,bench,order,date_format)

                        self.logger.info(f"[POST] bench={bench_name}, order={order_name}")
                        print(f"[POST] bench={bench_name}, order={order_name}")

                        results = self.fetch_pages(payload)

                        for r in results:
                            r.insert(0, order_name)
                            r.insert(0, bench_name)
                            r.insert(0, self.board)

                        all_results.extend(results)
                        time.sleep(5)

                df = pd.DataFrame(all_results, columns=columns)
                self.logger.info(f"NGT Data fetched: {len(df)} rows")
                df.head(4)
                return df

            except Exception as e:
                self.logger.exception(e)

                if attempt == retries:
                    self.logger.error("Retries exhausted. Returning Null Df.")
                    return pd.DataFrame()

                time.sleep(min(5 * attempt, 30))

    # ------------------------------------------------------------------
    # POST-PROCESSING (UNCHANGED)
    # ------------------------------------------------------------------

    def filter_data(self, df: pd.DataFrame) -> pd.DataFrame:
        df = df.copy()

        df["_priority"] = df["status"].str.upper().eq("DISPOSED")
        df = df.sort_values(
            by="_priority",
            ascending=False
        ).drop(columns="_priority")

        df["pdf_link"] = None

        for idx, row in df.iterrows():
            if str(row["status"]).upper() != "DISPOSED":
                break

            url = row["link"]
            pdf_link = self.fetch_pdf_link(url)
            time.sleep(2)

            df.at[idx, "pdf_link"] = pdf_link
            if not pdf_link:
                self.logger.info(f"No PDF found for {url}")

        return df
    
    
    def fetch_pdf_link(self, url):
        try:
            resp = self.session.get(url, verify=False)
            resp.raise_for_status()

            if "Invalid Captcha" in resp.text:
                raise RuntimeError("Session expired")

            soup = BeautifulSoup(resp.text, "html.parser")

            # --- scan rows ---
            for tr in soup.find_all("tr"):

                # # script method
                # script_tag = tr.find("script")
                # if script_tag:
                #     raw = (script_tag.string or "").strip()
                #     if raw.endswith(".pdf"):
                #         return self.base_site + raw

                # myFunctionTest method
                for a in tr.find_all("a", onclick=True):
                    onclick = a.get("onclick", "")
                    if "myFunctionTest" in onclick:
                        match = re.search(r"'([^']+)'", onclick)
                        if match:
                            encoded = match.group(1)
                            return f"{self.base_site}/gen_pdf_test.php?filepath={encoded}"

            return None

        except Exception as e:
            self.logger.warning(f"Failed for {url}: {e}")
            return None