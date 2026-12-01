import os
import io
import json
import pandas as pd
import boto3
from botocore.exceptions import BotoCoreError, ClientError
from dotenv import load_dotenv
import mysql.connector


# ==============================================================================
# 0. CONFIGURAÇÕES
# ==============================================================================

load_dotenv()
BUCKET_SILVER = os.getenv("S3_BUCKET_SILVER")
BUCKET_GOLD = os.getenv("S3_BUCKET_GOLD")

PREFIXO_SILVER = "silver/detalhado/"   # de onde lemos
PASTA_COMPARACAO = "comparacao/"       # comparação de cada empresa -> comparacao/<id_da_empresa>.json
PASTA_SEM_EMPRESA = "sem_empresa"      # servidores que não estão no banco

FUSO_COLETA = "America/Sao_Paulo"

# Limite de CSVs lidos por execução (evita ler o histórico inteiro quando
# algum servidor cadastrado nunca tem duas coletas, ex: desligado)
MAX_ARQUIVOS_LIDOS = int(os.getenv("COMPARACAO_MAX_ARQUIVOS", "200"))

# coluna do CSV -> nome da chave no JSON
METRICAS = {
    "cpu_use_percent":    "cpu",
    "ram_use_percent":    "ram",
    "disk_use_percent":   "disco",
    "network_sent":       "rede_enviada",
    "network_received":   "rede_recebida",
    "package_drop_total": "pacotes_perdidos",
}


# ==============================================================================
# 1. FUNÇÕES AUXILIARES
# ==============================================================================
def meio_termo_por_grupo(df, chaves, colunas):
    """Ponto médio entre a MÉDIA e a MEDIANA de cada grupo (mesmo critério do etls2g)."""
    grupos = df.groupby(chaves)[colunas]
    return (grupos.mean() + grupos.median()) / 2


def decimal_ou_nulo(valor):
    """Número com até 2 casas. Valor vazio (NaN) vira null no JSON."""
    return None if pd.isna(valor) else round(float(valor), 2)


def iso_utc(timestamp):
    """Formata como 2026-10-10T15:00:00Z."""
    return timestamp.strftime("%Y-%m-%dT%H:%M:%SZ")


def formatar_mac(mac):
    """E0D55DAA58E3 -> E0:D5:5D:AA:58:E3 (o mesmo formato que as Lambdas usam)."""
    if isinstance(mac, (bytes, bytearray)):
        mac = mac.decode()
    mac = str(mac).strip().replace(":", "").replace("-", "").upper()
    return ":".join(mac[i:i + 2] for i in range(0, len(mac), 2))


# ==============================================================================
# 2. EXTRACT
# ==============================================================================
def conectar_banco():
    """Conecta no MySQL com as variáveis de ambiente: DB_HOST, DB_PORT, DB_USER, DB_PASSWORD, DB_DATABASE."""
    return mysql.connector.connect(
        host=os.getenv("DB_HOST"),
        port=int(os.getenv("DB_PORT", "3306")),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
        database=os.getenv("DB_DATABASE", "voltix"),
        connection_timeout=10,
    )


def carregar_empresas():
    """
    Lê do banco a empresa dona de cada servidor e o nome da instância (tabela instancia).
    Devolve {mac: {"empresa_id": id_da_empresa, "nome": nome_da_instancia}}.
    """
    print(f"[BANCO] Conectando em '{os.getenv('DB_HOST')}' (banco '{os.getenv('DB_DATABASE', 'voltix')}')...")
    conexao = conectar_banco()
    try:
        cursor = conexao.cursor()
        cursor.execute("SELECT endereco_mac, empresa_id, nome FROM instancia WHERE deletado_em IS NULL")
        empresas = {
            formatar_mac(mac): {"empresa_id": str(empresa_id), "nome": nome}
            for mac, empresa_id, nome in cursor.fetchall()
        }
    finally:
        conexao.close()

    print(f"[BANCO] {len(empresas)} servidor(es) cadastrado(s).")
    return empresas


def carregar_ultimas_execucoes(s3_client, macs_esperados=None):
    """
    Para CADA servidor (MAC), acha os dois CSVs mais recentes em que ele aparece:
    a última e a penúltima coleta daquele servidor.
    Devolve (df_anterior, df_atual) só com os servidores que têm as duas, ou (None, None).
    """
    print(f"[EXTRACT] Listando '{PREFIXO_SILVER}' no bucket '{BUCKET_SILVER}'...")

    arquivos = []
    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=BUCKET_SILVER, Prefix=PREFIXO_SILVER):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".csv"):
                arquivos.append(obj)

    if len(arquivos) < 2:
        print("[Aviso] Não existem arquivos suficientes para comparação.")
        return None, None

    # Do mais recente para o mais antigo
    arquivos.sort(key=lambda obj: obj["LastModified"], reverse=True)

    def ler_arquivo(chave):
        resposta = s3_client.get_object(Bucket=BUCKET_SILVER, Key=chave)
        return pd.read_csv(io.BytesIO(resposta["Body"].read()), sep=";")

    atual = {}     # mac -> linhas da coleta mais recente daquele servidor
    anterior = {}  # mac -> linhas da penúltima coleta daquele servidor
    lidos = 0

    for obj in arquivos[:MAX_ARQUIVOS_LIDOS]:
        df = ler_arquivo(obj["Key"])
        lidos += 1

        if "mac_address" not in df.columns:
            print(f"[Aviso] '{obj['Key']}' não tem a coluna mac_address, ignorado.")
            continue

        df = df.dropna(subset=["mac_address"])
        df["mac_address"] = df["mac_address"].apply(formatar_mac)

        for mac, linhas in df.groupby("mac_address"):
            if mac not in atual:
                atual[mac] = linhas
            elif mac not in anterior:
                anterior[mac] = linhas

        # Para de ler quando todos os servidores cadastrados já têm as duas coletas
        if macs_esperados and all(mac in anterior for mac in macs_esperados):
            break

    print(f"[EXTRACT] {lidos} arquivo(s) lido(s).")

    sem_penultima = sorted(set(atual) - set(anterior))
    if sem_penultima:
        print(f"[Aviso] Servidores com só uma coleta (fora da comparação): {sem_penultima}")

    if not anterior:
        print("[Aviso] Nenhum servidor tem duas coletas para comparar.")
        return None, None

    print(f"[EXTRACT] {len(anterior)} servidor(es) com última e penúltima coleta.")

    df_atual = pd.concat([atual[mac] for mac in anterior], ignore_index=True)
    df_anterior = pd.concat(list(anterior.values()), ignore_index=True)
    return df_anterior, df_atual


# ==============================================================================
# 3. TRANSFORM
# ==============================================================================
def resumir_coleta(df):
    """
    O CSV detalhado tem várias leituras por servidor. Resume para UMA linha por MAC
    (meio-termo das métricas, última leitura e instancia_id), para o merge não
    multiplicar linhas.
    """
    faltando = [c for c in ["mac_address", "created_at", *METRICAS] if c not in df.columns]
    if faltando:
        raise ValueError(f"Colunas ausentes no Silver: {faltando}")

    df = df.copy()
    df = df.dropna(subset=["mac_address"])
    df["mac_address"] = df["mac_address"].apply(formatar_mac)

    # O CSV não tem fuso: é o horário local da coleta, convertido para UTC.
    df["created_at"] = (
        pd.to_datetime(df["created_at"], errors="coerce")
        .dt.tz_localize(FUSO_COLETA, ambiguous="NaT", nonexistent="NaT")
        .dt.tz_convert("UTC")
    )

    for coluna in METRICAS:
        df[coluna] = pd.to_numeric(df[coluna], errors="coerce")

    resumo = meio_termo_por_grupo(df, "mac_address", list(METRICAS))
    resumo["ultima_leitura"] = df.groupby("mac_address")["created_at"].max()
    if "instancia_id" in df.columns:
        resumo["instancia_id"] = df.groupby("mac_address")["instancia_id"].last()
    return resumo.reset_index()


def comparar_metricas(df_anterior, df_atual, empresas):
    """Compara a coleta anterior com a atual, por servidor (MAC)."""
    comparacao = resumir_coleta(df_atual).merge(
        resumir_coleta(df_anterior),
        on="mac_address",
        suffixes=("_atual", "_anterior"),
    )

    for coluna, nome in METRICAS.items():
        comparacao[f"variacao_{nome}"] = comparacao[f"{coluna}_atual"] - comparacao[f"{coluna}_anterior"]

    comparacao["empresa_id"] = comparacao["mac_address"].map(lambda mac: empresas.get(mac, {}).get("empresa_id"))
    comparacao["instancia_nome"] = comparacao["mac_address"].map(lambda mac: empresas.get(mac, {}).get("nome"))

    sem_empresa = sorted(comparacao.loc[comparacao["empresa_id"].isna(), "mac_address"].unique())
    if sem_empresa:
        print(f"[Aviso] Servidores sem empresa no banco (gravados em '{PASTA_SEM_EMPRESA}'): {sem_empresa}")

    print(f"[TRANSFORM] {len(comparacao)} servidor(es) presentes nas duas coletas.")
    return comparacao


def agrupar_por_empresa(comparacao):
    """
    Monta {empresa_id: [itens]}, cada item com:
      servidor, nome, mac_address, ultima_leitura, atual, penultima, variacao
    """
    grupos = {}
    for _, linha in comparacao.iterrows():
        empresa = linha["empresa_id"]
        chave = str(empresa) if pd.notna(empresa) else PASTA_SEM_EMPRESA

        instancia = linha.get("instancia_id_atual")
        servidor = instancia if pd.notna(instancia) else linha["mac_address"]
        if isinstance(servidor, float) and servidor.is_integer():
            servidor = int(servidor)

        ultima = linha["ultima_leitura_atual"]
        nome = linha["instancia_nome"]
        grupos.setdefault(chave, []).append({
            "servidor": servidor,
            "nome": nome if pd.notna(nome) else None,
            "mac_address": linha["mac_address"],
            "ultima_leitura": iso_utc(ultima) if pd.notna(ultima) else None,
            "atual": {nome: decimal_ou_nulo(linha[f"{col}_atual"]) for col, nome in METRICAS.items()},
            "penultima": {nome: decimal_ou_nulo(linha[f"{col}_anterior"]) for col, nome in METRICAS.items()},
            "variacao": {nome: decimal_ou_nulo(linha[f"variacao_{nome}"]) for nome in METRICAS.values()},
        })
    return grupos


# ==============================================================================
# 4. LOAD
# ==============================================================================
def salvar_json_no_s3(s3_client, dados, chave_s3):
    s3_client.put_object(
        Bucket=BUCKET_GOLD,
        Key=chave_s3,
        Body=json.dumps(dados, ensure_ascii=False, indent=2, allow_nan=False).encode("utf-8"),
        ContentType="application/json",
    )
    print(f"[LOAD] JSON salvo em: s3://{BUCKET_GOLD}/{chave_s3}")


# ==============================================================================
# 5. ORQUESTRAÇÃO / FLUXO PRINCIPAL
# ==============================================================================
def executar_comparacao():
    """Última x penúltima coleta de CADA servidor no Silver -> variação -> comparacao/<empresa>.json."""
    try:
        if not BUCKET_SILVER or not BUCKET_GOLD:
            raise ValueError("Defina as variáveis S3_BUCKET_SILVER e S3_BUCKET_GOLD.")

        s3_client = boto3.client("s3")

        empresas = carregar_empresas()

        df_anterior, df_atual = carregar_ultimas_execucoes(s3_client, set(empresas.keys()))
        if df_anterior is None or df_atual is None:
            print("[Info] Comparação não realizada.")
            return

        comparacao = comparar_metricas(df_anterior, df_atual, empresas)
        if comparacao.empty:
            print("[Info] Nenhum servidor em comum entre as duas coletas: nada foi gravado.")
            return

        grupos = agrupar_por_empresa(comparacao)
        for empresa_id, itens in grupos.items():
            salvar_json_no_s3(s3_client, itens, f"{PASTA_COMPARACAO}{empresa_id}.json")

        print(f"\n[SUCESSO] Comparação gravada para {len(grupos)} empresa(s).")

    except (BotoCoreError, ClientError) as err:
        print(f"[ERRO AWS] Falha na comunicação com o serviço S3: {err}")
        raise  # a Lambda registra a execução como ERRO
    except Exception as err:
        print(f"[ERRO COMPARACAO] Falha durante a execução do pipeline: {err}")
        raise


# ==============================================================================
# 6. PONTO DE ENTRADA DA LAMBDA
# ==============================================================================
def lambda_handler(event, context):
    """Chamada pela AWS quando um CSV novo chega em silver/detalhado/."""
    executar_comparacao()
    return {"statusCode": 200, "body": "Comparação atualizada"}


if __name__ == "__main__":
    executar_comparacao()