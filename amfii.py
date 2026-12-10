import os
import requests
import pandas as pd
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from app.schedular import scheduler_loop
from app.konstant import LOG_DIR
from app.logger import setup_logger

TZ = ZoneInfo("Asia/Kolkata") 

def get_dt_prev():
    return (datetime.now(TZ).date() - timedelta(days=1)).strftime("%d-%b-%Y")


def build_url(dt: str) -> str:
    return f"https://portal.amfiindia.com/DownloadNAVHistoryReport_Po.aspx?frmdt={dt}"


def get_dates():
    today = datetime.now(TZ).date()
    return {
        "today": today.strftime("%d-%b-%Y"),
        "plus_1": (today + timedelta(days=1)).strftime("%d-%b-%Y"),
        "plus_2": (today + timedelta(days=2)).strftime("%d-%b-%Y"),
        "minus_1": (today - timedelta(days=1)).strftime("%d-%b-%Y"),
    }



def save_amfi_nav():
    # dt = get_dt_prev()
    dates = get_dates()
    for day,dt in dates.items():
        
        url = build_url(dt)

        print(f"[INFO] Fetching for {dt}")    
        ts = datetime.now(TZ).strftime("%Y%m%d_%H%M%S")
        file_path = f"data/amfi_{dt}_{ts}.csv"

        response = requests.get(url, verify=False)
        response.raise_for_status()

        # Write exact AMFI output, unchanged
        with open(file_path, "w", encoding="utf-8") as f:
            f.write(response.text)
            
            
def save_current_nav():
    
    url = r"https://portal.amfiindia.com/spages/NAVAll.txt"
    response = requests.get(url, verify=False)
    response.raise_for_status()
    
    ts = datetime.now(TZ).strftime("%Y%m%d_%H%M%S")
    file_path = f"data/amfi_curr_{ts}.csv"
    # Write exact AMFI output, unchanged
    with open(file_path, "w", encoding="utf-8") as f:
        f.write(response.text)
        
        
def main():
    
    os.makedirs("data", exist_ok=True)
    
    #historical
    save_amfi_nav()
    
    #current
    save_current_nav()
    

if __name__ == "__main__":

    days = ["mon","tue","wed","thu","fri","sat","sun"]    
    time = [
        "0000", "0200", "0400", "0600", "0800",
        "1000", "1200", "1400", "1600", "1800",
        "2000", "2200"
    ]



    logger = setup_logger(name="amfi", base_dir=LOG_DIR, set_global=True)

    scheduler_loop(
        logger=logger,
        run_fn = main,
        sch_days=days,
        sch_time=time
    )
    