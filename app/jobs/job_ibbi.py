import os
from datetime import datetime
import pandas as pd
import shutil

from app.prg_ibbi import IBBI
from app.utils import Helper
from app.konstant import COMPANY_FILE

class IBBIJob:
    

    def __init__(self, data_dir, config, logger, mailer):
        self.config = config
        self.logger = logger
        self.mailer = mailer
        self.utils = Helper()
        self.data_dir = data_dir
        self.name = "IBBI DATA"
        
        print(self.data_dir)



    def run(self):
        date = datetime.now()
        timestamp = date.strftime('%d_%H_%M')
        today = date.strftime("%Y%m%d")

        try:
            self.logger.info(f"Running {self.name}")
            companies = pd.read_csv(COMPANY_FILE)["Search Query"].to_list()
            
            ibbi = IBBI(self.config)

            current_data = ibbi.get_data()
            self.logger.info("Raw data extracted.")

            output_dir = self.utils.create_dir(self.data_dir, date.strftime("%Y%m%d"))
            
            # ================ v2 =====================
            final_df = ibbi.filter_datav2(
                current_data,
                companies,
                self.config["filter_on"]
            )            
            norm_path =  os.path.join(output_dir, f"IBBI_RAW_{date.strftime('%Y%m%d')}.xlsx")
            
            with pd.ExcelWriter(norm_path, engine="openpyxl") as writer:
                for name, df in final_df.items():
                    self.utils.write_df_safe(writer, df, name[:31])
            shutil.copy2(norm_path, norm_path.replace(".xlsx", f"_ARCH_{today}.xlsx"))

            if self.mailer.send_enabled:
                self.mailer.send(
                    subject=f"{self.name}: {timestamp}",
                    body_html=f"<p>{self.name} completed.<br>*AUTOMATED MAIL*</p>",
                    attachments=[norm_path],
                    dev=False
                )
            self.logger.info("Content updated.")
            
            
            return norm_path
        
            # ================ v2 =====================
            
            # reference_file = os.path.join(self.data_dir, "IBBI_REFERENCE.xlsx")

            # --- compare ---
            # final_df, compared_df = ibbi.filter_data(
            #     current_data,
            #     reference_file,
            #     companies,
            #     self.config["filter_on"]
            # )
            
            # final_path = os.path.join(output_dir, f"IBBI_CHANGE_{date.strftime('%Y%m%d')}.xlsx")
            # raw_path = os.path.join(output_dir, f"IBBI_RAW_{date.strftime('%Y%m%d')}.xlsx")

            # # save final
            # with pd.ExcelWriter(final_path, engine="openpyxl") as writer:
            #     for name, df in final_df.items():
            #         self.utils.write_df_safe(writer, df, name[:31])

            # # save compared
            # with pd.ExcelWriter(raw_path, engine="openpyxl") as writer:
            #     for name, df in compared_df.items():
            #         self.utils.write_df_safe(writer, df, name[:31])

            
            # archive reference
            # shutil.copy2(reference_file, reference_file.replace(".xlsx", f"_ARCH_{today}.xlsx"))
            
            # # save reference
            # with pd.ExcelWriter(reference_file, engine="openpyxl", mode="w") as writer:
            #     for name, df in compared_df.items():
            #         df.drop(columns=["status"], errors="ignore").to_excel( writer, sheet_name=name[:31], index=False)

            # self.logger.info("Reference updated.")


            # if self.mailer.send_enabled:
            #     self.mailer.send(
            #         subject=f"{self.name}: {timestamp}",
            #         body_html=f"<p>{self.name} completed.<br>*AUTOMATED MAIL*</p>",
            #         attachments=[final_path, raw_path],
            #         dev=False
            #     )

            # return raw_path
            

        except Exception as e:
            self.logger.critical(e, exc_info=True)

            if self.mailer.send_enabled:
                self.mailer.error(
                    program=f"{self.name}: {timestamp}",
                    err=e,
                    dev=True
                )

            raise


    # def run(self):
    #     date = datetime.now()
    #     timestamp = date.strftime('%d_%H_%M')

    #     try:
    #         self.logger.info(f"Running {self.name}")
    #         ibbi = IBBI(self.config)

    #         # --- fetch ---
    #         current_data = ibbi.get_data()
    #         self.logger.info("Raw data extracted.")

    #         output_dir = self.utils.create_dir(self.data_dir, date.strftime("%Y%m%d"))
    #         reference_file = os.path.join(self.data_dir, "IBBI_REFERENCE.xlsx")

    #         # --- compare ---
    #         new_data, updated_data, prepared_data = ibbi.filter_data(
    #             current_data,
    #             reference_file
    #         )

    #         # --- build report (ONLY changes) ---
    #         report_data = {}

    #         for name in prepared_data:
    #             df = pd.concat([
    #                 new_data.get(name, pd.DataFrame()), 
    #                 updated_data.get(name, pd.DataFrame())
    #                 ],ignore_index=True 
    #             )
    #             if "record_status" in df.columns:
    #                 df = df.sort_values(by="record_status")

    #             report_data[name] = df


    #         # --- save report ---
    #         excel_path = os.path.join(output_dir, f"IBBI_CHANGES_{date.strftime('%Y%m%d')}.xlsx")

    #         with pd.ExcelWriter(excel_path, engine="openpyxl") as writer:
    #             for name, df in report_data.items():
    #                 self.utils.write_df_safe(writer, df, name[:31])

    #         self.logger.info(f"Report saved: {excel_path}")


    #         # --- archive reference ---
    #         if os.path.exists(reference_file):
    #             archive_path = os.path.join(
    #                 self.data_dir,
    #                 f"IBBI_ARCHIVE_{date.strftime('%Y%m%d')}.xlsx"
    #             )
    #             shutil.copy(reference_file, archive_path)
    #             self.logger.info(f"Reference archived: {archive_path}")


    #         # --- update reference ---
    #         with pd.ExcelWriter(reference_file, engine="openpyxl", mode="w") as writer:
    #             for name, df in prepared_data.items():
    #                 df.to_excel(writer, sheet_name=name[:31], index=False)

    #         self.logger.info("Reference updated.")


    #         if self.mailer.send_enabled:
    #             self.mailer.send(
    #                 subject=f"{self.name}: {timestamp}",
    #                 body_html=f"<p>{self.name} completed.<br>*AUTOMATED MAIL*</p>",
    #                 attachments=[excel_path],
    #                 dev=False
    #             )

    #         return excel_path

    #     except Exception as e:
    #         self.logger.critical(e, exc_info=True)

    #         if self.mailer.send_enabled:
    #             self.mailer.error(
    #                 program=f"{self.name}: {timestamp}",
    #                 err=e,
    #                 dev=True
    #             )

    #         raise