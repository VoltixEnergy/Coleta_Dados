import os
import io
import json
import re
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import pandas as pd
import boto3
import mysql.connector as driver_mysql  
from botocore.exceptions import BotoCoreError, ClientError
from dotenv import load_dotenv

load_dotenv()

BUCKET_SILVER = os.getenv("S3_BUCKET_SILVER")
BUCKET_GOLD = os.getenv("S3_BUCKET_GOLD")

BUCKET_SILVER_BEFORE_PREFIX = "logs/"
BUCKET_SILVER_AFTER_PREFIX = "logs/processed/"

BUCKET_GOLD_PREFIX = "logs/"

TIMEZONE = ZoneInfo("America/Sao_Paulo")
HISTORIC_BUCKET_MINUTES = 20
HISTORIC_WINDOW_HOURS = 12
HISTORIC_BUCKETS = 36
MAX_SERVER_ITEMS = 5
MAX_TOP_LOGS = 5
LOGS_WINDOW_HOURS = None

def get_data_from_database(connection):
  query = """
    SELECT empresa_id, endereco_mac, nome
    FROM instancia
    WHERE deletado_em IS NULL
      AND status = 1 
  """

  try:
    cursor = connection.cursor()
    cursor.execute(query)
    database_response = cursor.fetchall()
  finally:
    connection.close()

  return database_response

def organize_data_to_dict(data):
  companies_with_instances = dict()

  for line in data:

    company_id = line[0]
    instance_mac_address = line[1]
    # instance_name = line[2]

    if not company_id in companies_with_instances:
      companies_with_instances[company_id] = [instance_mac_address]
    else:
      companies_with_instances[company_id].append(instance_mac_address)

  return companies_with_instances


def normalize_mac(mac):
  if mac is None or pd.isna(mac):
    return ""

  return str(mac).replace(":", "").replace("-", "").upper().strip()


def normalize_message(msg):
  if msg is None or pd.isna(msg):
    return ""

  normalized_message = re.sub(r"\d+(\.\d+)?", "#", str(msg))
  normalized_message = re.sub(r"\s+", " ", normalized_message).strip()
  return normalized_message


def gold_key(company_id):
  return f"{BUCKET_GOLD_PREFIX}{company_id}.json"


def get_reference_time():
  reference_time = os.getenv("GOLD_REFERENCE_TIME")
  if reference_time:
    parsed_time = datetime.fromisoformat(reference_time)
    if parsed_time.tzinfo is None:
      return parsed_time
    return parsed_time.astimezone(TIMEZONE).replace(tzinfo=None)

  return datetime.now(TIMEZONE).replace(tzinfo=None)


def build_instance_lookup(database_response):
  instance_lookup = {}

  for company_id, instance_mac_address, instance_name in database_response:
    mac_norm = normalize_mac(instance_mac_address)
    if not mac_norm:
      continue

    label = (instance_name or "").strip() if instance_name else ""
    instance_lookup[mac_norm] = {
      "empresa_id": company_id,
      "nome": label if label else mac_norm
    }

  return instance_lookup


def build_historic_chart(df, reference_time=None):
  if reference_time is None:
    reference_time = get_reference_time()

  window_end = pd.Timestamp(reference_time).floor(f"{HISTORIC_BUCKET_MINUTES}min")
  bucket_range = pd.date_range(end=window_end, periods=HISTORIC_BUCKETS, freq=f"{HISTORIC_BUCKET_MINUTES}min")
  window_start = bucket_range[0]
  window_limit = window_end + pd.Timedelta(minutes=HISTORIC_BUCKET_MINUTES)

  # Labels vêm da ETL (mesmo referencial de tempo dos dados), o front só plota.
  labels = [bucket.strftime("%H:%M") for bucket in bucket_range]
  empty_data = [[0] * HISTORIC_BUCKETS, [0] * HISTORIC_BUCKETS, [0] * HISTORIC_BUCKETS]

  if df.empty:
    return {"labels": labels, "data": empty_data}

  df_window = df[(df["created_at"] >= window_start) & (df["created_at"] < window_limit)].copy()
  if df_window.empty:
    return {"labels": labels, "data": empty_data}

  df_window["bucket"] = df_window["created_at"].dt.floor(f"{HISTORIC_BUCKET_MINUTES}min")
  grouped = (
    df_window.groupby(["level", "bucket"]).size().rename("count").reset_index()
  )

  historic = []
  for level in ["INFO", "WARN", "ERROR"]:
    level_series = (
      grouped[grouped["level"] == level]
      .set_index("bucket")["count"]
      .reindex(bucket_range, fill_value=0)
    )
    historic.append([int(value) for value in level_series.tolist()])

  return {"labels": labels, "data": historic}


def build_server_chart(df):
  if df.empty:
    return {"labels": [], "data": []}

  errors_df = df[df["level"] == "ERROR"]
  if errors_df.empty:
    return {"labels": [], "data": []}

  grouped = (
    errors_df.groupby("instance_name").size().rename("count").reset_index()
  )
  grouped = grouped[grouped["count"] > 0]
  if grouped.empty:
    return {"labels": [], "data": []}

  grouped = grouped.sort_values(by=["count", "instance_name"], ascending=[False, True]).head(MAX_SERVER_ITEMS)

  labels = grouped["instance_name"].tolist()
  data = [int(value) for value in grouped["count"].tolist()]
  return {"labels": labels, "data": data}


def apply_logs_window(df, logs_window_hours):
  if logs_window_hours is None or df.empty:
    return df

  max_datetime = df["created_at"].max()
  min_datetime = max_datetime - pd.Timedelta(hours=logs_window_hours)
  return df[df["created_at"] >= min_datetime].copy()


def build_top_logs(df, logs_window_hours=LOGS_WINDOW_HOURS):
  df_source = apply_logs_window(df, logs_window_hours)
  df_source = df_source[df_source["level"].isin(["ERROR", "WARN"])].copy()

  if df_source.empty:
    return []

  df_source["message_normalized"] = df_source["message"].map(normalize_message)

  # WARN agrupa pela mensagem normalizada; ERROR agrupa só pelos 36 primeiros
  # caracteres da mensagem original (igual ao get_distinct_errors).
  df_source["message_group_key"] = df_source["message_normalized"]
  error_mask = df_source["level"] == "ERROR"
  df_source.loc[error_mask, "message_group_key"] = df_source.loc[error_mask, "message"].str[:36]

  group_keys = ["level", "scope", "message_group_key"]

  grouped = (
    df_source.groupby(group_keys)
    .agg(
      count=("message", "size"),
      initial_dt=("created_at", "min"),
      end_dt=("created_at", "max"),
      message=("message", "first")
    )
    .reset_index()
  )

  stacktrace_map = (
    df_source[df_source["stacktrace"].str.strip() != ""]
    .groupby(group_keys)["stacktrace"]
    .first()
    .to_dict()
  )

  instance_rows = (
    df_source.groupby(group_keys + ["instance_name"])["container_name"]
    .agg(lambda values: sorted({str(value) for value in values if str(value).strip()}))
    .reset_index()
  )
  instance_map = {}
  grouped_instances = (
    instance_rows.groupby(group_keys)
    .agg(
      instance_names=("instance_name", list),
      containers=("container_name", list)
    )
    .reset_index()
  )
  for row in grouped_instances.to_dict(orient="records"):
    group_tuple = (row["level"], row["scope"], row["message_group_key"])
    instance_map[group_tuple] = dict(zip(row["instance_names"], row["containers"]))

  grouped["stacktrace"] = grouped.apply(
    lambda row: stacktrace_map.get((row["level"], row["scope"], row["message_group_key"]), ""),
    axis=1
  )
  grouped["instances"] = grouped.apply(
    lambda row: instance_map.get((row["level"], row["scope"], row["message_group_key"]), {}),
    axis=1
  )

  grouped = grouped.sort_values(by=["count", "scope", "message"], ascending=[False, True, True])

  errors = grouped[grouped["level"] == "ERROR"].head(MAX_TOP_LOGS)
  remaining = MAX_TOP_LOGS - len(errors)
  warnings = grouped[grouped["level"] == "WARN"].head(remaining) if remaining > 0 else grouped.iloc[0:0]
  selected = pd.concat([errors, warnings], ignore_index=True)

  output = []
  for row in selected.to_dict(orient="records"):
    output.append({
      "level": row["level"],
      "initialDate": pd.Timestamp(row["initial_dt"]).strftime("%Hh%M"),
      "endDate": pd.Timestamp(row["end_dt"]).strftime("%Hh%M"),
      "scope": row["scope"],
      "count": int(row["count"]),
      "message": row["message"],
      "stacktrace": row["stacktrace"],
      "instances": row["instances"]
    })

  return output


def build_last_modification(reference_time=None):
  if reference_time is None:
    reference_time = get_reference_time()

  moment = pd.Timestamp(reference_time)
  return f"Última atualização em {moment.strftime('%d/%m/%Y')} às {moment.strftime('%H:%M')}"


def build_company_payload(df_company, reference_time=None):
  logs_volume = get_log_levels(df_company)
  status = get_application_status(df_company)
  distincts_errors = get_distinct_errors(df_company)

  return {
    "lastModification": build_last_modification(reference_time),
    "chart": {
      "historic": build_historic_chart(df_company, reference_time=reference_time),
      "server": build_server_chart(df_company)
    },
    "kpis": {
      "status": status,
      "errorRate": get_error_rate(logs_volume["total"], logs_volume["errors"]),
      "logsVolume": logs_volume,
      "errorCounting": len(distincts_errors)
    },
    "logs": build_top_logs(df_company)
  }


def upload_json_to_gold(s3_client, company_id, payload):
  gold_object_key = gold_key(company_id)
  payload_json = json.dumps(payload, ensure_ascii=False)
  s3_client.put_object(
    Bucket=BUCKET_GOLD,
    Key=gold_object_key,
    Body=payload_json.encode("utf-8"),
    ContentType="application/json"
  )
  print(f"[LOAD] Gold atualizado em s3://{BUCKET_GOLD}/{gold_object_key}")


def move_processed_files(s3_client, keys):
  for key in keys:
    destination_key = key.replace(BUCKET_SILVER_BEFORE_PREFIX, BUCKET_SILVER_AFTER_PREFIX, 1)
    s3_client.copy_object(
      Bucket=BUCKET_SILVER,
      CopySource={"Bucket": BUCKET_SILVER, "Key": key},
      Key=destination_key
    )
    s3_client.delete_object(Bucket=BUCKET_SILVER, Key=key)

  print(f"[LOAD] {len(keys)} arquivo(s) movido(s) para '{BUCKET_SILVER_AFTER_PREFIX}'.")

def get_window_bounds(reference_time):
  # Mesma janela do gráfico histórico: 36 buckets de 20 min (12h), fim exclusivo.
  window_end = pd.Timestamp(reference_time).floor(f"{HISTORIC_BUCKET_MINUTES}min")
  window_start = window_end - pd.Timedelta(minutes=(HISTORIC_BUCKETS - 1) * HISTORIC_BUCKET_MINUTES)
  window_limit = window_end + pd.Timedelta(minutes=HISTORIC_BUCKET_MINUTES)
  return window_start, window_limit


def load_csvs_from_silver(s3_client, reference_time=None):
  if reference_time is None:
    reference_time = get_reference_time()

  cutoff = datetime.now(ZoneInfo("UTC")) - timedelta(hours=HISTORIC_WINDOW_HOURS + 1)

  new_files, recent_processed = [], []
  paginator = s3_client.get_paginator("list_objects_v2")
  for page in paginator.paginate(Bucket=BUCKET_SILVER, Prefix=BUCKET_SILVER_BEFORE_PREFIX):
    for obj in page.get("Contents", []):
      if not obj["Key"].endswith(".csv"):
        continue
      if obj["Key"].startswith(BUCKET_SILVER_AFTER_PREFIX):
        if obj["LastModified"] >= cutoff:
          recent_processed.append(obj)
      else:
        new_files.append(obj)

  # Todos os arquivos novos devem ser movidos para processed/, mesmo que
  # seus logs estejam fora da janela (senão seriam relidos a cada execução).
  read_keys = [obj["Key"] for obj in new_files]

  if not new_files and not recent_processed:
    return pd.DataFrame(), read_keys

  df_list = []
  for obj in new_files + recent_processed:
    resposta = s3_client.get_object(Bucket=BUCKET_SILVER, Key=obj["Key"])
    current_df = pd.read_csv(io.BytesIO(resposta["Body"].read()), sep=";")
    current_df["created_at"] = (
          pd.to_datetime(current_df["created_at"], format="%d/%m/%Y %H:%M:%S", errors="coerce")
            .dt.tz_localize("UTC")
            .dt.tz_convert(TIMEZONE)
            .dt.tz_localize(None)
          )
    current_df[["message", "scope", "stacktrace"]] = current_df[["message", "scope", "stacktrace"]].fillna("")
    df_list.append(current_df)

  df = pd.concat(df_list, ignore_index=True)
  df = df[df["created_at"].notna()].copy()

  # Limita TODO o payload (gráficos, KPIs e top logs) às últimas 12h
  window_start, window_limit = get_window_bounds(reference_time)
  df = df[(df["created_at"] >= window_start) & (df["created_at"] < window_limit)].copy()

  return df, read_keys

def get_log_levels(df: pd.DataFrame):
  distinct_count = df.groupby("level").count()
  distinct_mac_address = distinct_count.get("mac_address")
  total = int(distinct_mac_address.sum())
  info = int(distinct_mac_address.get("INFO", 0))
  warn = int(distinct_mac_address.get("WARN", 0))
  error = int(distinct_mac_address.get("ERROR", 0))

  return {
    "total": total,
    "infos": info,
    "warnings": warn,
    "errors": error
  }

def get_error_rate(total: int, error: int):
  if total == 0 or error == 0:
    return 0
  

  error_rate = error / total * 100

  return float(f"{error_rate:.2f}")

def get_application_status(df: pd.DataFrame):
  containers_count = int(df.get("containers_count").mean())
  active_containers_count = int(df.get("active_containers_count").mean())

  message = "Sem Operação"

  if containers_count == 0 or active_containers_count == 0:
    return {
      "message": message, 
      "containersCount": containers_count, 
      "activeContainersCount": active_containers_count
    }

  active_containers_rate = active_containers_count / containers_count * 100
  
  if active_containers_rate < 25:
    message = "Capacidade Criticamente Reduzida"
  elif active_containers_rate < 50:
    message = "Capacidade Moderadamente Reduzida"
  elif active_containers_rate < 75:
    message = "Capacidade Reduzida"
  elif active_containers_rate < 90:
    message = "Capacidade Levemente Reduzida"
  else:
    message = "Operação Normal"

  return {
    "message": message, 
    "containersCount": containers_count, 
    "activeContainersCount": active_containers_count
  }

def get_distinct_errors(df: pd.DataFrame):
  errors_already_readed = []
  error_messages = df.loc[df['level'] == "ERROR", ['message']]

  for _, row in error_messages.iterrows():
    substring_row = row["message"][:36]

    if substring_row not in errors_already_readed:
      errors_already_readed.append(substring_row)

  return errors_already_readed


def main_pipeline():
  try:
    connection = driver_mysql.connect(
      host=os.getenv("DB_HOST", "localhost"),
      port=int(os.getenv("DB_PORT", "3306")),
      user=os.getenv("DB_USER"),
      password=os.getenv("DB_PASSWORD"),
      database=os.getenv("DB_NAME", "voltix"),
    )
    database_response = get_data_from_database(connection)
  except Exception as e:
    print(f"[EXTRACT] Erro na conexão com o banco de dados: {e}")
    raise
  
  companies_with_instances = organize_data_to_dict(database_response)
  instance_lookup = build_instance_lookup(database_response)
  print(f"[EXTRACT] {len(companies_with_instances)} empresa(s) ativa(s) encontrada(s) no banco.")

  reference_time = get_reference_time()
  move_processed = os.getenv("MOVE_PROCESSED", "true").lower() == "true"

  try:
    s3_client = boto3.client("s3")
    df, processed_keys = load_csvs_from_silver(s3_client, reference_time=reference_time)
  except Exception as e:
    print(f"[EXTRACT] Erro na conexão com o bucket: {e}")
    raise

  if df.empty:
    print("[INFO] Fluxo interrompido: nenhum dado para processar.")
    if move_processed and processed_keys:
      move_processed_files(s3_client, processed_keys)
    return

  df["message"] = df["message"].fillna("")
  df["scope"] = df["scope"].fillna("")
  df["stacktrace"] = df["stacktrace"].fillna("")
  df["mac_norm"] = df["mac_address"].map(normalize_mac)

  company_map = {key: value["empresa_id"] for key, value in instance_lookup.items()}
  name_map = {key: value["nome"] for key, value in instance_lookup.items()}
  df["empresa_id"] = df["mac_norm"].map(company_map)
  df["instance_name"] = df["mac_norm"].map(name_map)
  df["instance_name"] = df["instance_name"].fillna(df["mac_norm"])

  unknown_macs = sorted(df[df["empresa_id"].isna()]["mac_norm"].dropna().unique().tolist())
  if unknown_macs:
    print(f"[Aviso] MAC(s) não encontrada(s) no banco: {', '.join(unknown_macs)}")

  df = df[df["empresa_id"].notna()].copy()
  if df.empty:
    print("[INFO] Fluxo interrompido: nenhum log com MAC conhecido.")
    if move_processed and processed_keys:
      move_processed_files(s3_client, processed_keys)
    return

  for company_id, df_company in df.groupby("empresa_id"):
    payload = build_company_payload(df_company.copy(), reference_time=reference_time)
    upload_json_to_gold(s3_client, company_id, payload)

  if move_processed and processed_keys:
    move_processed_files(s3_client, processed_keys)

  print(f"[INFO] Pipeline concluído para {df['empresa_id'].nunique()} empresa(s).")


def run_section_9_tests():
  print("[INFO] Executando testes locais da seção 9...")

  company_id = "empresa-a"
  instance_lookup = {
    "10B5886E4DE9": {"empresa_id": company_id, "nome": "MDM São Paulo"},
    "20B5886E4DE9": {"empresa_id": company_id, "nome": "MDM Rio"},
    "30B5886E4DE9": {"empresa_id": company_id, "nome": "MDM Recife"},
    "40B5886E4DE9": {"empresa_id": company_id, "nome": "MDM BH"},
    "50B5886E4DE9": {"empresa_id": company_id, "nome": "MDM Floripa"},
    "60B5886E4DE9": {"empresa_id": company_id, "nome": "MDM Manaus"}
  }

  assert normalize_mac("10:B5:88:6E:4D:E9") == "10B5886E4DE9"

  base_time = pd.Timestamp("2026-11-16 20:00:00")
  logs_rows = []

  logs_rows.append({
    "mac_address": "10:B5:88:6E:4D:E9",
    "containers_count": 10,
    "active_containers_count": 9,
    "container_name": "mdm-1",
    "level": "ERROR",
    "scope": "UDP Server",
    "message": "Pacote repetido, descartado: id=3 seq=71 kWh=0.00003 ts=1794833996500",
    "stacktrace": "",
    "created_at": base_time - timedelta(minutes=70)
  })
  logs_rows.append({
    "mac_address": "10:B5:88:6E:4D:E9",
    "containers_count": 10,
    "active_containers_count": 9,
    "container_name": "mdm-2",
    "level": "ERROR",
    "scope": "UDP Server",
    "message": "Pacote repetido, descartado: id=1 seq=2170 kWh=0.00002 ts=1794834996500",
    "stacktrace": "stack: erro pacotes",
    "created_at": base_time - timedelta(minutes=50)
  })
  logs_rows.append({
    "mac_address": "20:B5:88:6E:4D:E9",
    "containers_count": 10,
    "active_containers_count": 8,
    "container_name": "mdm-3",
    "level": "ERROR",
    "scope": "S3 Client",
    "message": "Erro upload S3 Request ID 123456789 Extended Request ID 999999",
    "stacktrace": "stacktrace s3",
    "created_at": base_time - timedelta(minutes=45)
  })

  for index in range(10):
    warning_label = chr(ord("A") + index)
    logs_rows.append({
      "mac_address": "30:B5:88:6E:4D:E9",
      "containers_count": 10,
      "active_containers_count": 8,
      "container_name": f"warn-{index}",
      "level": "WARN",
      "scope": "Validation",
      "message": f"Warning de validação codigo {warning_label}",
      "stacktrace": "",
      "created_at": base_time - timedelta(minutes=40 - index)
    })

  logs_rows.extend([
    {
      "mac_address": "40:B5:88:6E:4D:E9",
      "containers_count": 10,
      "active_containers_count": 8,
      "container_name": "mdm-4",
      "level": "INFO",
      "scope": "Health",
      "message": "Container ativo 1",
      "stacktrace": "",
      "created_at": base_time - timedelta(minutes=30)
    },
    {
      "mac_address": "50:B5:88:6E:4D:E9",
      "containers_count": 10,
      "active_containers_count": 8,
      "container_name": "mdm-5",
      "level": "INFO",
      "scope": "Health",
      "message": "Container ativo 2",
      "stacktrace": "",
      "created_at": base_time - timedelta(minutes=20)
    },
    {
      "mac_address": "60:B5:88:6E:4D:E9",
      "containers_count": 10,
      "active_containers_count": 8,
      "container_name": "mdm-6",
      "level": "INFO",
      "scope": "DB",
      "message": "Falha banco codigo 500",
      "stacktrace": "",
      "created_at": base_time - timedelta(minutes=15)
    },
    {
      "mac_address": "10:B5:88:6E:4D:E9",
      "containers_count": 10,
      "active_containers_count": 8,
      "container_name": "mdm-old",
      "level": "INFO",
      "scope": "Health",
      "message": "Muito antigo",
      "stacktrace": "",
      "created_at": base_time - timedelta(hours=13)
    }
  ])

  df = pd.DataFrame(logs_rows)
  df[["message", "scope", "stacktrace"]] = df[["message", "scope", "stacktrace"]].fillna("")
  df["created_at"] = pd.to_datetime(df["created_at"])
  df["mac_norm"] = df["mac_address"].map(normalize_mac)
  df["empresa_id"] = df["mac_norm"].map({key: value["empresa_id"] for key, value in instance_lookup.items()})
  df["instance_name"] = df["mac_norm"].map({key: value["nome"] for key, value in instance_lookup.items()})

  df_company = df[df["empresa_id"] == company_id].copy()

  historic = build_historic_chart(df_company, reference_time=base_time)
  assert len(historic["labels"]) == HISTORIC_BUCKETS
  assert historic["labels"][-1] == base_time.floor("20min").strftime("%H:%M")
  assert len(historic["data"]) == 3
  assert all(len(item) == HISTORIC_BUCKETS for item in historic["data"])
  in_window_count = len(
    df_company[
      (df_company["created_at"] >= (base_time.floor("20min") - pd.Timedelta(minutes=(HISTORIC_BUCKETS - 1) * HISTORIC_BUCKET_MINUTES)))
      & (df_company["created_at"] < (base_time.floor("20min") + pd.Timedelta(minutes=20)))
    ]
  )
  assert sum(sum(item) for item in historic["data"]) == in_window_count
  assert any(value == 0 for value in historic["data"][0] + historic["data"][1] + historic["data"][2])

  server = build_server_chart(df_company)
  assert len(server["labels"]) == len(server["data"])
  assert len(server["labels"]) <= 5

  top_logs = build_top_logs(df_company)
  assert len(top_logs) == 5
  assert top_logs[0]["level"] == "ERROR"
  assert top_logs[1]["level"] == "ERROR"
  assert top_logs[2]["level"] == "WARN"
  assert top_logs[3]["level"] == "WARN"
  assert top_logs[4]["level"] == "WARN"
  assert top_logs[0]["count"] == 2
  assert re.match(r"^\d{2}h\d{2}$", top_logs[0]["initialDate"]) is not None
  assert re.match(r"^\d{2}h\d{2}$", top_logs[0]["endDate"]) is not None

  payload = build_company_payload(df_company, reference_time=base_time)
  json.dumps(payload, ensure_ascii=False)
  assert payload["lastModification"] == "Última atualização em 16/11/2026 às 20:00"

  print("[INFO] Testes da seção 9 executados com sucesso.")
  
def lambda_handler(event, context):
  main_pipeline()
  return {"statusCode": 200, "body": "Gold atualizado"}

if __name__ == "__main__":
  run_local_tests = os.getenv("RUN_SECTION9_TESTS", "false").lower() == "true"
  if run_local_tests:
    run_section_9_tests()
  else:
    main_pipeline()