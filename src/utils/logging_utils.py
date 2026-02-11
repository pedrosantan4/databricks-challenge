# Databricks notebook source
import logging
import sys

# COMMAND ----------

class TqdmLoggingHandler(logging.StreamHandler):
    """
    Deprecated: Mantido para compatibilidade, mas agora usa logging.StreamHandler padrão
    já que o tqdm foi removido do projeto.
    """
    def __init__(self, level=logging.NOTSET):
        super().__init__(sys.stdout)
        self.setLevel(level)
