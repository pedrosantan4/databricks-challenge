# Databricks notebook source
# MAGIC %md
# MAGIC # Transformação Silver: Balança Comercial
# MAGIC
# MAGIC Limpeza, padronização e tipagem dos dados da Balança Comercial (Bronze -> Silver).
# MAGIC
# MAGIC import os
# MAGIC import sys
# MAGIC import json
# MAGIC import logging
# MAGIC import tqdm
# MAGIC from pyspark.sql import SparkSession
# MAGIC from pyspark.sql.functions import col, trim, lower, when, count, lit, upper
# MAGIC from dotenv import load_dotenv
# MAGIC import unicodedata
# MAGIC from azure.storage.blob import ContainerClient
# MAGIC
# MAGIC # Carrega variáveis de ambiente
# MAGIC load_dotenv()
# MAGIC
# MAGIC # Configuração robusta de caminhos (Híbrido Local/Databricks)
# MAGIC try:
# MAGIC     base_dir = os.path.dirname(os.path.abspath(__file__))
# MAGIC except NameError:
# MAGIC     base_dir = os.getcwd()
# MAGIC
# MAGIC # Navega para cima até encontrar a pasta 'src' para definir o project_root
# MAGIC project_root = base_dir
# MAGIC while not os.path.exists(os.path.join(project_root, 'src')) and project_root != os.path.dirname(project_root):
# MAGIC     project_root = os.path.dirname(project_root)
# MAGIC
# MAGIC # Fallback: se não achou src, usa o base_dir (assume execução na raiz ou flat)
# MAGIC if not os.path.exists(os.path.join(project_root, 'src')):
# MAGIC     project_root = base_dir
# MAGIC
# MAGIC # Adiciona src ao path para importar utils
# MAGIC src_path = os.path.join(project_root, 'src')
# MAGIC if src_path not in sys.path:
# MAGIC     sys.path.append(src_path)
# MAGIC
# MAGIC hadoop_home = os.path.join(project_root, 'hadoop')
# MAGIC if os.path.exists(hadoop_home):
# MAGIC     os.environ['HADOOP_HOME'] = hadoop_home
# MAGIC     # Adiciona bin ao PATH se não estiver
# MAGIC     hadoop_bin = os.path.join(hadoop_home, 'bin')
# MAGIC     if hadoop_bin not in os.environ['PATH']:
# MAGIC         os.environ['PATH'] += os.pathsep + hadoop_bin
# MAGIC     # print(f"✅ HADOOP_HOME configurado: {hadoop_home}")
# MAGIC
# MAGIC import utils.config as config
# MAGIC from utils.transformations import BaseTransform, normalize_column_name
# MAGIC from utils.logging_utils import TqdmLoggingHandler
# MAGIC
# MAGIC # Configura Logger Global
# MAGIC logger = logging.getLogger("BronzeToSilver_Balanca")
# MAGIC logger.setLevel(logging.INFO)
# MAGIC if not logger.handlers:
# MAGIC     try:
# MAGIC         handler = TqdmLoggingHandler()
# MAGIC         handler.setFormatter(logging.Formatter('%(asctime)s - %(message)s', datefmt='%H:%M:%S'))
# MAGIC         logger.addHandler(handler)
# MAGIC     except Exception:
# MAGIC         # Fallback para handler padrão se TqdmLoggingHandler falhar
# MAGIC         handler = logging.StreamHandler(sys.stdout)
# MAGIC         logger.addHandler(handler)

# COMMAND ----------

def get_spark_session():
    """Cria e configura a sessão Spark com suporte a Delta e Azure."""
    builder = SparkSession.builder \
        .appName("BronzeToSilver_BalancaComercial") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.jars.packages", "org.apache.hadoop:hadoop-azure:3.3.4,com.microsoft.azure:azure-storage:8.6.6,io.delta:delta-spark_2.12:3.0.0") \
        .config("spark.driver.extraJavaOptions", "-Divy.message.logger.level=4 -Dlog4j.rootCategory=ERROR") \
        .config("spark.sql.parquet.enableVectorizedReader", "false") \
        .config("spark.sql.parquet.int96RebaseModeInRead", "CORRECTED") \
        .config("spark.sql.parquet.int96RebaseModeInWrite", "CORRECTED") \
        .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED") \
        .config("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED") \
        .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2") \
        .config("spark.speculation", "false") \
        .config("spark.hadoop.mapreduce.fileoutputcommitter.cleanup-failures.ignored", "true") \
        .config("spark.hadoop.fs.azure.enable.check.access", "false") \
        .master("local[*]")

    spark = builder.getOrCreate()
    
    # Configuração de Logs para reduzir verbosidade
    spark.sparkContext.setLogLevel("ERROR")
    logging.getLogger("py4j").setLevel(logging.ERROR)
    
    return spark

# COMMAND ----------

# configure_azure_access removido (agora usa config.configure_spark_access)

# COMMAND ----------

def list_raw_folders(prefix="balancacomercial/"):
    """Lista as pastas dentro do prefixo especificado no container RAW."""
    raw_container_url = config.get_target_url("raw")
    if not raw_container_url:
        raise ValueError("URL do container RAW não encontrada.")
    
    # ContainerClient precisa da URL completa com SAS
    container_client = ContainerClient.from_container_url(raw_container_url)
    blobs = container_client.list_blobs(name_starts_with=prefix)
    
    folders = set()
    for blob in blobs:
        name = blob.name
        # Remove o prefixo base para pegar as subpastas
        relative_path = name[len(prefix):]
        if '/' in relative_path:
            # Pega a primeira parte do caminho relativo (nome da subpasta)
            subfolder = relative_path.split('/')[0]
            if subfolder:
                folders.add(subfolder)
    
    return sorted(list(folders))

# COMMAND ----------

def delete_virtual_directory(container_url, folder_name):
    """
    Remove todos os blobs que começam com o folder_name para simular overwrite de diretório.
    Necessário para evitar 'DirectoryIsNotEmpty' no WASBS com Spark Local.
    """
    try:
        container_client = ContainerClient.from_container_url(container_url)
        # O prefixo deve incluir o caminho base dentro do container
        # No caso da balança: balancacomercial/{folder_name}
        prefix = f"balancacomercial/{folder_name}/" # Adicionado / no final para garantir folder
        
        logger.info(f"  🔍 Buscando arquivos para deletar com prefixo: {prefix} no container {container_client.container_name}")
        blobs = container_client.list_blobs(name_starts_with=prefix)
        batch = []
        count = 0
        for blob in blobs:
            batch.append(blob.name)
            count += 1
            # Deleta em batches pequenos ou um a um
            container_client.delete_blob(blob.name)
            
        if count > 0:
            logger.info(f"  🗑️ Limpeza prévia: {count} arquivos removidos de {prefix}")
            
    except Exception as e:
        logger.warning(f"  ⚠️ Erro ao tentar limpar diretório {folder_name}: {e}")

# COMMAND ----------

def load_schema(schema_path):
    """Carrega o arquivo JSON de schema (tenta UTF-8, fallback para Latin1)."""
    try:
        # Tenta primeiro UTF-8 (padrão JSON)
        with open(schema_path, 'r', encoding='utf-8') as f:
            return json.load(f)
    except UnicodeDecodeError:
        logger.warning(f"⚠️ Aviso: Falha com UTF-8, tentando Latin1 para {schema_path}")
        # Fallback para Latin1 (ISO-8859-1)
        with open(schema_path, 'r', encoding='latin1') as f:
            return json.load(f)
    except Exception as e:
        logger.error(f"❌ Erro ao carregar schema JSON de {schema_path}: {e}")
        return {}

def get_schema_mapping(folder_name, schema):
    """
    Retorna o mapeamento de colunas adequado para a pasta com base no nome.
    Lógica:
    - Se tem '_mun', usa mapping EXP_2021_MUN ou IMP_2021_MUN
    - Senão, usa EXPO_2021 ou IMP_2021
    """
    folder_lower = folder_name.lower()
    
    is_mun = "_mun" in folder_lower
    is_exp = "exp" in folder_lower
    is_imp = "imp" in folder_lower
    
    key = None
    if is_mun:
        if is_exp: key = "EXP_2021_MUN"
        elif is_imp: key = "IMP_2021_MUN"
    else:
        if is_exp: key = "EXPO_2021"
        elif is_imp: key = "IMP_2021"
        
    if key and key in schema:
        logger.info(f"  🔍 Schema selecionado: {key}")
        return schema[key]
    
    logger.warning(f"  ⚠️ Nenhum schema específico encontrado para '{folder_name}'. Usando normalização padrão.")
    return {}

# COMMAND ----------

def process_balanca_comercial():
    logger.info(f"\n🚀 Iniciando processamento Balança Comercial: Bronze -> Silver")
    
    # Carregar Schema usando o project_root global calculado no início do script
    schema_path = os.path.join(project_root, 'docs', 'schemas', 'balanca_schema.json')
    
    logger.info(f"📄 Carregando schema de: {schema_path}")
    full_schema = load_schema(schema_path)

    # 1. Identificar pastas para processar
    try:
        folders = list_raw_folders()
        logger.info(f"📂 Pastas encontradas em 'balancacomercial/': {folders}")
    except Exception as e:
        logger.error(f"❌ Erro ao listar pastas: {e}")
        return

    if not folders:
        logger.warning("⚠️ Nenhuma pasta encontrada para processar.")
        return

    # 2. Inicializar Spark
    spark = get_spark_session()
    protocol = config.configure_spark_access(spark)
    
    # URLs base
    base_url_raw = f"{config.get_base_path('raw', 'target', protocol)}/balancacomercial"
    base_url_trusted = f"{config.get_base_path('trusted', 'target', protocol)}/balancacomercial"

    # 3. Processar cada pasta individualmente
    pbar = tqdm.tqdm(folders, desc="Processando Pastas")
    for folder_name in pbar:
        pbar.set_description(f"Processando: {folder_name}")
        
        source_path = f"{base_url_raw}/{folder_name}"
        target_path = f"{base_url_trusted}/{folder_name}"
        
        try:
            logger.info(f"  📂 Lendo dados de: {source_path}")
            
            # Tenta ler como Delta/Parquet (Balança Comercial pode ter sido ingerida como Delta)
            try:
                df = spark.read.format("delta").load(source_path)
            except Exception:
                logger.warning(f"  ⚠️ Falha ao ler como Delta em {source_path}, tentando Parquet...")
                df = spark.read.option("recursiveFileLookup", "true").parquet(source_path)
            
            count_records = df.count()
            logger.info(f"  📊 Registros encontrados: {count_records}")
            
            if count_records == 0:
                logger.warning("  ⚠️ Pasta vazia ou sem dados válidos. Pulando.")
                continue

            # --- Transformações ---
            
            # Selecionar mapping do schema
            mapping = get_schema_mapping(folder_name, full_schema)

            # Utilizando a classe BaseTransform para orquestrar as limpezas
            logger.info("  🔧 Aplicando pipeline de transformações (BaseTransform)...")
            
            transformer = BaseTransform(df)
            
            # Aplica renomeação se houver mapping, senão normaliza
            if mapping:
                transformer.rename_columns(mapping)
            else:
                transformer.normalize_headers()
            
            df_clean = (transformer
                        .trim_strings()     # Remove espaços em branco
                        .upper_strings()    # Padroniza para caixa alta (ajuda em joins futuros)
                        .drop_duplicates()  # Remove linhas idênticas
                        .treat_nulls()      # Trata nulos básicos
                        .get_dataframe())
            
            # Exibe amostra
            # logger.info("  👀 Amostra dos dados tratados:")
            # df_clean.show(3)
            
            # --- Escrita ---
            
            # if trusted_url:
            #     delete_virtual_directory(trusted_url, folder_name)

            logger.info(f"  💾 Salvando em: {target_path}")
            
            # Verifica colunas para particionamento (usando nomes novos do schema se aplicável)
            cols = df_clean.columns
            partition_cols = []
            
            # Tenta identificar colunas de ano/mes (pode ser CO_ANO ou ano, dependendo do mapping)
            potential_year_cols = ['ano', 'co_ano', 'CO_ANO']
            potential_month_cols = ['mes', 'co_mes', 'CO_MES']
            
            for c in potential_year_cols:
                if c in cols: 
                    partition_cols.append(c)
                    break # Pega só um
            
            for c in potential_month_cols:
                if c in cols: 
                    partition_cols.append(c)
                    break
            
            # Configuração para escrita em Delta
            logger.info("  💾 Salvando em formato Delta...")
            writer = df_clean.write.format("delta") \
                .mode("overwrite") \
                .option("overwriteSchema", "true")
            
            if partition_cols:
                logger.info(f"    Particionando por: {partition_cols}")
                writer = writer.partitionBy(*partition_cols)
                
            writer.save(target_path)
            
            # Otimização Delta (Z-ORDER e Compactação)
            logger.info("  ⚡ Executando OPTIMIZE e VACUUM...")
            try:
                # Configura tamanho alvo do arquivo para OPTIMIZE (10MB)
                spark.conf.set("spark.databricks.delta.optimize.maxFileSize", config.DELTA_OPTIMIZE_FILE_SIZE)
                
                # Otimização
                spark.sql(f"OPTIMIZE delta.`{target_path}`")
                
                # Limpeza (Mantém 60 dias de histórico conforme config)
                spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
                spark.sql(f"VACUUM delta.`{target_path}` RETAIN {config.DELTA_VACUUM_RETENTION_DAYS * 24} HOURS")
            except Exception as e:
                logger.warning(f"  ⚠️ Otimização não executada (pode exigir Databricks Runtime ou Spark configurado): {e}")

            logger.info(f"  ✅ Pasta {folder_name} concluída!")
            
        except Exception as e:
            logger.error(f"  ❌ Erro ao processar pasta {folder_name}: {str(e)}")

    logger.info("\n🏁 Processamento global finalizado.")
    try:
        spark.stop()
    except Exception:
        pass

# COMMAND ----------

if __name__ == "__main__":
    process_balanca_comercial()
